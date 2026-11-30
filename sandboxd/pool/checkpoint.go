package pool

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/projecteru2/core/log"
	"golang.org/x/sync/singleflight"

	"github.com/cocoonstack/sandbox/sandboxd/store"
	"github.com/cocoonstack/sandbox/sandboxd/store/peer"
	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

const (
	DeleteFleet DeleteScope = iota
	DeleteLocal
)

var (
	ErrBadName           = errors.New("invalid checkpoint name")
	ErrUnknownCheckpoint = errors.New("unknown checkpoint")
	ErrHealBusy          = errors.New("too many checkpoint heals in flight")
)

// DeleteScope selects how far a checkpoint delete reaches; fleet-wide is the zero value.
type DeleteScope int

// Checkpoint captures a claimed sandbox's state under a fresh id; the source keeps running.
func (m *Manager) Checkpoint(ctx context.Context, id string, cred Cred, name, tenant string) (types.Checkpoint, error) {
	sb, ok := m.resolve(id, cred)
	if !ok {
		return types.Checkpoint{}, ErrUnknownSandbox
	}
	if name != "" && !types.NameRe.MatchString(name) {
		return types.Checkpoint{}, fmt.Errorf("%w: %q must match %s", ErrBadName, name, types.NameRe)
	}
	if !sb.Key.Capturable() {
		return types.Checkpoint{}, ErrNoEgressFork
	}
	if err := m.pressure.diskErr(); err != nil {
		return types.Checkpoint{}, fmt.Errorf("checkpoint %s: %w", sb.ID, err)
	}
	// A started capture must finish even if the caller hangs up.
	ctx = context.WithoutCancel(ctx)
	ckpt, _, err := m.publishCheckpoint(ctx, sb, store.CheckpointID(randHex(8)), name, tenant, "", false)
	if err != nil {
		return types.Checkpoint{}, err
	}
	m.counters.checkpoints.Add(1)
	m.mu.Lock()
	vmName := sb.VMName
	m.mu.Unlock()
	m.recordUsage(ctx, usage.Event{Event: "checkpoint", ID: sb.ID, VMName: vmName, Tenant: sb.Tenant, Reference: ckpt.ID})
	return ckpt, nil
}

// ClaimCheckpoint provisions a fresh claim cloned from a checkpoint, attributed to tenant.
func (m *Manager) ClaimCheckpoint(ctx context.Context, ckptID string, o ClaimOptions) (*types.Sandbox, error) {
	ckpt, err := m.loadCheckpoint(ctx, ckptID)
	if err != nil {
		return nil, err
	}
	hold, err := m.holdClaims(1, o.Tenant)
	if err != nil {
		return nil, err
	}
	defer m.dropHold(hold)
	return m.claimLoaded(ctx, ckpt, o, hold)
}

// ClaimCheckpointHeal claims a checkpoint held only by a peer, pulling it first.
func (m *Manager) ClaimCheckpointHeal(ctx context.Context, ckptID string, o ClaimOptions) (*types.Sandbox, error) {
	if m.heals.peers == nil || !store.CheckpointIDRe.MatchString(ckptID) {
		return nil, ErrUnknownCheckpoint
	}
	// Resolving moves a guest memory image, so quota rejects a full node before that cost
	hold, err := m.holdClaims(1, o.Tenant)
	if err != nil {
		return nil, err
	}
	defer m.dropHold(hold)
	ckpt, err := m.healCheckpoint(ctx, ckptID)
	if err != nil {
		return nil, err
	}
	return m.claimLoaded(ctx, ckpt, o, hold)
}

// Checkpoints lists tenant's checkpoints, newest first, hiding archive wake images.
func (m *Manager) Checkpoints(ctx context.Context, tenant string) ([]types.Checkpoint, error) {
	metas, err := m.ckpts.Metas(ctx, store.CheckpointPrefix)
	if err != nil {
		return nil, fmt.Errorf("list checkpoints: %w", err)
	}
	pinned := m.pinnedArchiveCks()
	ckpts := make([]types.Checkpoint, 0, len(metas))
	for _, rec := range metas {
		ckpt, err := parseCheckpoint(rec.Meta)
		if err != nil || !tenantOwns(tenant, ckpt.Tenant) {
			continue
		}
		if _, archived := pinned[ckpt.ID]; archived || ckpt.Archive {
			continue
		}
		ckpts = append(ckpts, ckpt)
	}
	slices.SortFunc(ckpts, func(a, b types.Checkpoint) int { return b.CreatedAt.Compare(a.CreatedAt) })
	return ckpts, nil
}

// DeleteCheckpoint removes a checkpoint's snapshot and record, broadcasting when fleet-scoped.
func (m *Manager) DeleteCheckpoint(ctx context.Context, ckptID, tenant string, scope DeleteScope) error {
	if !store.CheckpointIDRe.MatchString(ckptID) {
		return ErrUnknownCheckpoint
	}
	defer m.recs.lockRec(ckptID)()
	ckpt, err := m.loadCheckpoint(ctx, ckptID)
	if err != nil {
		m.heals.veto(ckptID)
		return err
	}
	if !tenantOwns(tenant, ckpt.Tenant) {
		return ErrUnknownCheckpoint
	}
	// ckpt.Archive guards wake images store-wide; the pin set guards uncommitted local ones
	if ckpt.Archive || m.archiveCkPinned(ckptID) {
		return ErrUnknownCheckpoint
	}
	if err := m.ckpts.Delete(ctx, ckptID); err != nil {
		return fmt.Errorf("delete checkpoint: %w", err)
	}
	m.heals.veto(ckptID)
	// A shared backend has no per-node replicas to chase.
	if scope == DeleteFleet && m.peerDelete != nil && !m.ckptsShared {
		m.peerDelete(context.WithoutCancel(ctx), ckptID)
	}
	return nil
}

// HasCheckpoint answers the ownership probe: a branchable local record, never a fetch.
func (m *Manager) HasCheckpoint(ctx context.Context, ckptID string) bool {
	ckpt, err := m.loadCheckpoint(ctx, ckptID)
	return err == nil && !ckpt.Archive
}

// FetchCheckpoint materializes a checkpoint's export for a peer transfer.
func (m *Manager) FetchCheckpoint(ctx context.Context, ckptID string) (string, []byte, func(), error) {
	if _, err := m.loadCheckpoint(ctx, ckptID); err != nil {
		return "", nil, nil, err
	}
	unlock := m.recs.rlockRec(ckptID)
	dir, meta, _, err := m.ckpts.Fetch(ctx, ckptID)
	if err != nil {
		unlock()
		if errors.Is(err, store.ErrNotFound) {
			return "", nil, nil, ErrUnknownCheckpoint
		}
		return "", nil, nil, fmt.Errorf("fetch checkpoint: %w", err)
	}
	// The read lock spans the transfer so a delete cannot pull the export from under it
	return dir, meta, unlock, nil
}

func (m *Manager) publishCheckpoint(ctx context.Context, sb *types.Sandbox, ckID, name, tenant, from string, archive bool) (types.Checkpoint, string, error) {
	ckpt := types.Checkpoint{
		ID:           ckID,
		Name:         name,
		SandboxID:    sb.ID,
		Key:          sb.Key,
		Tenant:       tenant,
		CreatedAt:    time.Now(),
		PolicySource: sb.PolicySource,
		NoEgress:     sb.NoEgress,
		Archive:      archive,
	}
	if archive {
		ckpt.Node = m.nodeID
	}
	staging, err := m.ckpts.Stage(ckpt.ID)
	if err != nil {
		return types.Checkpoint{}, "", fmt.Errorf("stage checkpoint: %w", err)
	}
	defer func() { _ = os.RemoveAll(staging) }()
	srcSnap, _, guestEnv, tun, err := m.exportSource(ctx, sb, filepath.Join(staging, store.ExportDir), from)
	if err != nil {
		return types.Checkpoint{}, "", fmt.Errorf("checkpoint %s: %w", sb.ID, err)
	}
	ckpt.GuestEnv, ckpt.TunOff, ckpt.TunProfile, ckpt.EgressLimit = guestEnv, !tun.On, tun.Profile, m.egressLimit(sb)
	meta, err := json.Marshal(ckpt)
	if err != nil {
		return types.Checkpoint{}, "", fmt.Errorf("encode checkpoint meta: %w", err)
	}
	if err := os.WriteFile(filepath.Join(staging, store.MetaFile), meta, 0o600); err != nil {
		return types.Checkpoint{}, "", fmt.Errorf("write checkpoint meta: %w", err)
	}
	if err := m.ckpts.Publish(ctx, staging, ckpt.ID, sb.ID); err != nil {
		return types.Checkpoint{}, "", fmt.Errorf("commit checkpoint: %w", err)
	}
	return ckpt, srcSnap, nil
}

// claimLoaded re-fetches under the record lock, so a delete racing the pre-check cannot slip in.
func (m *Manager) claimLoaded(ctx context.Context, ckpt types.Checkpoint, o ClaimOptions, hold *claimHold) (*types.Sandbox, error) {
	if err := m.checkEnv(o.Env); err != nil {
		return nil, err
	}
	defer m.recs.rlockRec(ckpt.ID)()
	if ckpt.Archive || !tenantOwns(o.Tenant, ckpt.Tenant) {
		return nil, ErrUnknownCheckpoint // a wake image, not a branchable checkpoint
	}
	dir, _, _, err := m.ckpts.Fetch(ctx, ckpt.ID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, ErrUnknownCheckpoint
	}
	if err != nil {
		return nil, fmt.Errorf("fetch checkpoint: %w", err)
	}
	sb, err := m.provisionAged(ctx, ckpt.Key, dir)
	if err != nil {
		return nil, err
	}
	o.apply(sb)
	sb.FromCheckpoint = ckpt.ID
	sb.PolicySource, sb.NoEgress = ckpt.PolicySource, ckpt.NoEgress
	sb.TunOff, sb.TunProfile, sb.EgressLimit = ckpt.TunOff, ckpt.TunProfile, ckpt.EgressLimit
	out, err := m.finalize(ctx, sb, o.TTL, ckpt.GuestEnv, hold)
	if err == nil {
		m.counters.claimsClone.Add(1)
	}
	return out, err
}

// healCheckpoint dedups concurrent heals onto one detached flight; only the wait honors ctx.
func (m *Manager) healCheckpoint(ctx context.Context, ckptID string) (types.Checkpoint, error) {
	if ckpt, err := m.loadCheckpoint(ctx, ckptID); err == nil {
		return ckpt, nil
	}
	resCh := m.heals.flights.DoChan(ckptID, func() (any, error) {
		return m.runHeal(context.WithoutCancel(ctx), ckptID)
	})
	select {
	case res := <-resCh:
		if res.Err != nil {
			return types.Checkpoint{}, res.Err
		}
		return res.Val.(types.Checkpoint), nil
	case <-ctx.Done():
		return types.Checkpoint{}, ctx.Err()
	}
}

// runHeal stages and pulls without ckptID's record lock: a pull runs up to 30 minutes.
func (m *Manager) runHeal(ctx context.Context, ckptID string) (types.Checkpoint, error) {
	select {
	case m.heals.sem <- struct{}{}:
		defer func() { <-m.heals.sem }()
	default:
		return types.Checkpoint{}, ErrHealBusy
	}
	m.heals.mark(ckptID)
	staging, err := m.ckpts.Stage(ckptID)
	if err != nil {
		m.heals.clear(ckptID)
		return types.Checkpoint{}, fmt.Errorf("stage healed checkpoint: %w", err)
	}
	defer func() { _ = os.RemoveAll(staging) }()
	validate := func(dir string) error { return validateHealedCheckpoint(dir, ckptID) }
	if err := m.heals.peers.Pull(ctx, ckptID, staging, validate); err != nil {
		m.heals.clear(ckptID)
		if errors.Is(err, store.ErrNotFound) {
			return types.Checkpoint{}, ErrUnknownCheckpoint
		}
		return types.Checkpoint{}, fmt.Errorf("heal checkpoint: %w", err)
	}
	if err := syncFiles(staging); err != nil {
		m.heals.clear(ckptID)
		return types.Checkpoint{}, fmt.Errorf("sync healed checkpoint: %w", err)
	}

	defer m.recs.lockRec(ckptID)()
	if aborted := m.heals.clear(ckptID); aborted {
		return types.Checkpoint{}, ErrUnknownCheckpoint // a concurrent delete vetoed this heal
	}
	if ckpt, err := m.loadCheckpoint(ctx, ckptID); err == nil {
		return ckpt, nil // published by another path while this one staged
	}
	if err := m.ckpts.Publish(ctx, staging, ckptID, ""); err != nil {
		return types.Checkpoint{}, fmt.Errorf("publish healed checkpoint: %w", err)
	}
	return m.loadCheckpoint(ctx, ckptID)
}

// pinnedArchiveCks is the set of wake-image ids the listing hides and delete/TTL must spare.
func (m *Manager) pinnedArchiveCks() map[string]struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	pinned := m.store.checkpointReferences()
	maps.Copy(pinned, m.pendingCks)
	return pinned
}

func (m *Manager) sweepExpiredCheckpoints(ctx context.Context) {
	ttl := m.view.Load().ckptTTL
	if ttl <= 0 || !m.sweeps.ckpt.CompareAndSwap(false, true) {
		return
	}
	defer m.sweeps.ckpt.Store(false)
	logger := log.WithFunc("pool.sweepExpiredCheckpoints")
	// Checkpoints hides archive images, so the TTL never reaches one; reapPurge retires them
	ckpts, err := m.Checkpoints(ctx, "")
	if err != nil {
		logger.Warnf(ctx, "list for retention: %v", err)
		return
	}
	cutoff := time.Now().Add(-ttl)
	for _, ckpt := range ckpts {
		if ckpt.CreatedAt.After(cutoff) {
			continue
		}
		unlock := m.recs.lockRec(ckpt.ID)
		err := m.ckpts.Delete(ctx, ckpt.ID)
		unlock()
		if err != nil {
			logger.Warnf(ctx, "expire %s: %v", ckpt.ID, err)
		}
	}
}

func (m *Manager) loadCheckpoint(ctx context.Context, ckptID string) (types.Checkpoint, error) {
	if !store.CheckpointIDRe.MatchString(ckptID) {
		return types.Checkpoint{}, ErrUnknownCheckpoint
	}
	raw, err := m.ckpts.ReadMeta(ctx, ckptID)
	if errors.Is(err, store.ErrNotFound) {
		return types.Checkpoint{}, ErrUnknownCheckpoint
	}
	if err != nil {
		return types.Checkpoint{}, fmt.Errorf("read checkpoint: %w", err)
	}
	return parseCheckpoint(raw)
}

// checkpointHeals runs peer pulls; mu guards pending and aborted, so a delete can veto a heal still staging.
type checkpointHeals struct {
	peers            *peer.Healer
	sem              chan struct{}
	flights          singleflight.Group
	mu               sync.Mutex
	pending, aborted map[string]struct{}
}

func (h *checkpointHeals) mark(ckptID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pending[ckptID] = struct{}{}
}

func (h *checkpointHeals) clear(ckptID string) (aborted bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.pending, ckptID)
	_, aborted = h.aborted[ckptID]
	delete(h.aborted, ckptID)
	return aborted
}

// veto aborts a pending heal so its publish cannot resurrect a deleted checkpoint.
func (h *checkpointHeals) veto(ckptID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, pending := h.pending[ckptID]; pending {
		h.aborted[ckptID] = struct{}{}
	}
}

// validateHealedCheckpoint checks a staged pull's shape: a bad record suppresses later heals.
func validateHealedCheckpoint(staging, wantID string) error {
	raw, err := os.ReadFile(filepath.Join(staging, store.MetaFile)) //nolint:gosec // staging dir is this manager's own
	if err != nil {
		return fmt.Errorf("read healed meta: %w", err)
	}
	ckpt, err := parseCheckpoint(raw)
	if err != nil {
		return fmt.Errorf("parse healed meta: %w", err)
	}
	if ckpt.ID != wantID {
		return fmt.Errorf("healed record id %q does not match requested %q", ckpt.ID, wantID)
	}
	if ckpt.Archive {
		return fmt.Errorf("healed record %s is a wake image, not a checkpoint", wantID)
	}
	if keyErr := ckpt.Key.Validate(); keyErr != nil {
		return fmt.Errorf("healed record %s has an invalid key: %w", wantID, keyErr)
	}
	if !ckpt.Key.Capturable() {
		// Publishing a non-branchable key would poison the id and suppress a good owner
		return fmt.Errorf("healed record %s has a non-branchable (egress) key", wantID)
	}
	export, err := os.ReadDir(filepath.Join(staging, store.ExportDir))
	if err != nil {
		return fmt.Errorf("healed record %s missing export dir: %w", wantID, err)
	}
	// An export with no regular file clones to nothing; deeper content is cocoon's own format
	if !slices.ContainsFunc(export, func(e os.DirEntry) bool { return e.Type().IsRegular() }) {
		return fmt.Errorf("healed record %s has no export content", wantID)
	}
	entries, err := os.ReadDir(staging)
	if err != nil {
		return fmt.Errorf("read staging: %w", err)
	}
	for _, e := range entries {
		if e.Name() != store.MetaFile && e.Name() != store.ExportDir {
			return fmt.Errorf("healed record %s has unexpected entry %q", wantID, e.Name())
		}
	}
	return nil
}

func parseCheckpoint(raw []byte) (types.Checkpoint, error) {
	var ckpt types.Checkpoint
	if err := json.Unmarshal(raw, &ckpt); err != nil {
		return types.Checkpoint{}, ErrUnknownCheckpoint
	}
	return ckpt, nil
}

func syncFiles(dir string) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		f, err := os.Open(path) //nolint:gosec // walked under our staging dir
		if err != nil {
			return err
		}
		return errors.Join(f.Sync(), f.Close())
	})
}

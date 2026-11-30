package pool

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/archives"
	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

// Adopt takes over a claim whose owner's lease expired and reports whether this node owns it now; room adopts only while this node could admit the claim's wake, and the root needs no token match.
func (m *Manager) Adopt(ctx context.Context, id string, cred Cred, room bool) (bool, error) {
	if m.archives == nil {
		return false, nil
	}
	for {
		led := false
		adopted, err, _ := m.adoptFlights.Do(id, func() (any, error) {
			led = true
			return m.adoptArchived(ctx, id, cred, room)
		})
		if led || err != nil {
			return adopted.(bool), err
		}
		m.mu.Lock()
		_, held := m.resolveLocked(id, cred)
		m.mu.Unlock()
		if held {
			return true, nil
		}
	}
}

func (m *Manager) adoptArchived(ctx context.Context, id string, cred Cred, room bool) (bool, error) {
	m.mu.Lock()
	draining := m.draining
	_, held := m.resolveLocked(id, cred)
	fenced := m.adoptFenced()
	full := false
	if room {
		_, roomErr := m.wakeRoomErrLocked(true)
		full = roomErr != nil
	}
	m.mu.Unlock()
	switch {
	case draining:
		return false, nil
	case held:
		return true, nil
	case fenced, full:
		return false, nil
	}
	ctx = context.WithoutCancel(ctx)
	rec, ok, err := m.archives.Get(ctx, id)
	if err != nil || !ok {
		return false, err
	}
	if rec.Consumed || (!cred.Operator && !tokenMatches(cred.Token, rec.TokenSHA256)) || (!rec.Deadline.IsZero() && time.Now().After(rec.Deadline)) {
		return false, nil
	}
	sb := &types.Sandbox{}
	if err = json.Unmarshal(rec.Claim, sb); err != nil {
		return false, fmt.Errorf("adopt %s: decode claim: %w", id, err)
	}
	ckpt, err := m.loadCheckpoint(ctx, rec.Checkpoint)
	if err != nil {
		return false, fmt.Errorf("adopt %s: %w", id, err)
	}
	sb.Key = ckpt.Key
	if err = m.confirmAdoptedTun(ctx, sb); err != nil {
		return false, fmt.Errorf("adopt %s: confirm overlay address: %w", id, err)
	}
	epoch, err := m.archives.Take(ctx, id, rec.Epoch, m.nodeID)
	if errors.Is(err, archives.ErrLost) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("adopt %s: %w", id, err)
	}
	sb.Token, sb.TokenSHA256, sb.ArchiveCk, sb.ArchiveEpoch, sb.Deadline = cred.Token, "", rec.Checkpoint, epoch, rec.Deadline
	if cred.Operator {
		sb.Token, sb.TokenSHA256 = randHex(16), rec.TokenSHA256
	}
	sb.SetEnv(sb.Env)
	sb.Transition.Lock()
	defer sb.Transition.Unlock()
	m.mu.Lock()
	if sb.Deadline.IsZero() {
		sb.Deadline = m.retentionDeadline(sb.Key)
	}
	m.addClaimLocked(sb)
	js, adoptedAt, retention := m.store.set(sb), time.Now(), sb.Deadline
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.forgetClaim(ctx, sb)
		if _, releaseErr := m.archives.Release(ctx, id, epoch, m.nodeID); releaseErr != nil {
			log.WithFunc("pool.adoptArchived").Warnf(ctx, "release the row of %s after a failed adoption: %v", id, releaseErr)
		}
		return false, fmt.Errorf("adopt %s: persist claims: %w", id, err)
	}
	m.recordUsage(ctx, usage.Event{
		Time: adoptedAt, Event: "adopt", ID: id, Reference: rec.Checkpoint, Tenant: sb.Tenant, Deadline: retention,
		KeyHash: sb.Key.Hash(), Template: sb.Key.Template, Net: string(sb.Key.Net), Size: string(sb.Key.Size),
	})
	log.WithFunc("pool.adoptArchived").Infof(ctx, "adopted archived sandbox %s from %s", id, rec.Owner)
	return true, nil
}

// dropAdopted forgets a claim another node owns now and removes its local VM; an archive checkpoint is the new owner's.
func (m *Manager) dropAdopted(ctx context.Context, sb *types.Sandbox) {
	if teardown := m.forgetAdopted(ctx, sb); teardown != nil {
		teardown()
	}
}

// forgetAdopted forgets the claim at once and returns the removal of its VM; nil when the claim was already gone.
func (m *Manager) forgetAdopted(ctx context.Context, sb *types.Sandbox) func() {
	logger := log.WithFunc("pool.forgetAdopted")
	m.mu.Lock()
	ck, vm, snap := sb.ArchiveCk, sb.VMName, sb.HibernateSnap
	m.mu.Unlock()
	m.clearMark(ctx, ck)
	holds, ok := m.forgetClaim(ctx, sb)
	if !ok {
		return nil
	}
	return func() {
		m.out.Disarm(sb.ID, true)
		if vm != "" {
			m.removeOrRetry(ctx, vm, "", volumeTeardown{holds: holds})
		}
		m.dropSnap(ctx, snap)
		logger.Infof(ctx, "sandbox %s moved to another node", sb.ID)
	}
}

func (m *Manager) forgetClaim(ctx context.Context, sb *types.Sandbox) ([]types.Volume, bool) {
	m.mu.Lock()
	if !m.holdsLocked(sb) {
		m.mu.Unlock()
		return nil, false
	}
	holds := m.cancelVolumeRun(sb)
	m.dropClaimLocked(sb)
	js := m.store.del(sb.ID)
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.store.recommit(ctx, js)
	}
	return holds, true
}

func (m *Manager) deleteUnrowed(ctx context.Context, sb *types.Sandbox, rec archives.Record) {
	m.mu.Lock()
	cks := [...]string{sb.ArchivePending, sb.ReplicaPending, sb.ReplicaCk}
	m.mu.Unlock()
	if rec.Owner == m.nodeID {
		return
	}
	for _, ck := range cks {
		if ck != "" && ck != rec.Checkpoint {
			m.deleteOrphanArchiveCk(ctx, ck)
		}
	}
}

func (m *Manager) fenceHeldArchives(ctx context.Context) {
	if !m.sweeps.held.CompareAndSwap(false, true) {
		return
	}
	defer m.sweeps.held.Store(false)
	m.mu.Lock()
	held := map[string]*types.Sandbox{}
	for id, sb := range m.claimed {
		if sb.ArchiveCk != "" && sb.ArchiveEpoch != 0 {
			held[id] = sb
		}
	}
	m.mu.Unlock()
	if len(held) == 0 {
		return
	}
	rows, err := m.archives.Rows(ctx, slices.Collect(maps.Keys(held)))
	if err != nil {
		log.WithFunc("pool.fenceHeldArchives").Warnf(ctx, "check held archive rows: %v", err)
		return
	}
	for id, sb := range held {
		if rec, ok := rows[id]; !ok || rec.Owner != m.nodeID {
			m.fenceHeldArchive(ctx, sb)
		}
	}
}

func (m *Manager) fenceHeldArchive(ctx context.Context, sb *types.Sandbox) {
	if !sb.Transition.TryLock() {
		return
	}
	defer sb.Transition.Unlock()
	logger := log.WithFunc("pool.fenceHeldArchive")
	m.mu.Lock()
	live, epoch := m.holdsLocked(sb) && sb.ArchiveCk != "", sb.ArchiveEpoch
	m.mu.Unlock()
	if !live {
		return
	}
	rec, ok, err := m.archives.Get(ctx, sb.ID)
	switch {
	case err != nil:
		logger.Warnf(ctx, "check archive row %s: %v", sb.ID, err)
		return
	case ok && rec.Owner == m.nodeID:
		return
	}
	logger.Infof(ctx, "dropping archived %s held at epoch %d: its row is owned by %q at epoch %d", sb.ID, epoch, rec.Owner, rec.Epoch)
	m.dropAdopted(ctx, sb)
}

// fenceArchived settles loaded claims against their rows; false when the registry did not answer.
func (m *Manager) fenceArchived(ctx context.Context, claims map[string]*types.Sandbox) bool {
	if m.archives == nil {
		return true
	}
	logger := log.WithFunc("pool.fenceArchived")
	rows, err := m.archives.Rows(ctx, slices.Collect(maps.Keys(claims)))
	if err != nil {
		logger.Warnf(ctx, "archive fencing and orphan reclaim skipped: %v", err)
		return false
	}
	for id, sb := range claims {
		rec, ok := rows[id]
		drop := false
		switch {
		case sb.ArchiveCk != "" && sb.ArchiveEpoch == 0:
		case sb.ArchiveCk != "":
			epoch, kept, err := m.keepOwnRow(ctx, sb, rec, ok)
			switch {
			case err != nil:
				logger.Warnf(ctx, "re-arm archive row %s: %v", id, err)
			case kept:
				sb.ArchiveEpoch = epoch
			default:
				drop = true
			}
		case ok && rec.Owner != m.nodeID:
			drop = true
		case sb.HasReplica() && sb.ArchivePending == "":
			var moved bool
			var err error
			if !ok {
				moved, err = m.replicaGone(ctx, sb)
			}
			switch {
			case err != nil:
				logger.Warnf(ctx, "replica intent of %s left for the next settle: %v", id, err)
			case moved:
				drop = true
			default:
				if ok && !rec.Consumed {
					if rec.Checkpoint == sb.ReplicaPending {
						sb.ReplicaAt = time.Now()
					}
					sb.ReplicaCk, sb.ArchiveEpoch = rec.Checkpoint, rec.Epoch
				}
				sb.ReplicaPending = ""
			}
		case sb.ArchivePending != "" || ok && !rec.Consumed:
			moved, err := m.settleIntent(ctx, sb, sb.ArchivePending, rec, ok)
			switch {
			case err != nil:
				logger.Warnf(ctx, "archive intent of %s left for the next restart: %v", id, err)
			case moved:
				drop = true
			default:
				sb.ArchivePending = ""
			}
		}
		if drop {
			m.clearMark(ctx, sb.ArchiveCk)
			m.deleteUnrowed(ctx, sb, rec)
			delete(claims, id)
			logger.Infof(ctx, "dropped sandbox %s: another node holds it", id)
		}
	}
	return true
}

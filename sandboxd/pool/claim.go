package pool

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

// ClaimOptions is what a claim asks for beyond its key; the zero value takes every default.
type ClaimOptions struct {
	TTL             time.Duration
	OnExpire        types.ExpireAction
	Tenant          string
	ClaimRef        string
	Metadata        types.Metadata
	Volumes         []types.Volume
	NoEgress        bool
	RequirePromoted bool
	Env             types.Env
	// EgressClass is the tenant's egress class as its token resolved for this request.
	EgressClass string
	CPUWeight   int
}

func (o ClaimOptions) apply(sb *types.Sandbox) {
	sb.Tenant, sb.ClaimRef, sb.Metadata, sb.OnExpire, sb.NoEgress = o.Tenant, o.ClaimRef, o.Metadata, o.OnExpire.Or(""), o.NoEgress
	sb.EgressClass, sb.CPUWeight = o.EgressClass, o.CPUWeight
	sb.SetEnv(o.Env)
}

// ClaimWarm transfers ownership of a warm sandbox without provisioning; ErrNoWarm means empty.
func (m *Manager) ClaimWarm(ctx context.Context, key types.PoolKey, o ClaimOptions) (*types.Sandbox, error) {
	start := time.Now()
	volumeSpecs, applied, hold, err := m.admitOptions(ctx, key, o)
	if err != nil {
		return nil, err
	}
	defer m.dropHold(hold)
	reserved := applied
	defer func() { m.unreserveVolumes(reserved) }()
	m.mu.Lock()
	var sb *types.Sandbox
	if p := m.pools[key]; p != nil {
		p.noteArrival(start)
		sb = p.popWarm()
	}
	m.mu.Unlock()
	m.kickRefill()
	if sb == nil {
		return nil, ErrNoWarm
	}
	if volumeErr := m.applyVolumes(ctx, sb, volumeSpecs, applied); volumeErr != nil {
		m.abortVolumeClaim(ctx, sb.VMName, &reserved)
		return nil, volumeErr
	}
	o.apply(sb)
	reserved = nil
	out, err := m.finalize(ctx, sb, o.TTL, false, hold)
	if err == nil {
		m.counters.claimsWarm.Add(1)
		m.counters.claimWarmLatency.observe(time.Since(start))
		if o.CPUWeight != 0 {
			go m.settleCPUWeight(context.WithoutCancel(ctx), sb.ID, true)
		}
	}
	return out, err
}

// ClaimProvision creates a claim-ready sandbox, a golden clone or a cold boot; with RequirePromoted only a promoted template serves it.
func (m *Manager) ClaimProvision(ctx context.Context, key types.PoolKey, o ClaimOptions) (*types.Sandbox, error) {
	start := time.Now()
	volumeSpecs, applied, hold, err := m.admitOptions(ctx, key, o)
	if err != nil {
		return nil, err
	}
	defer m.dropHold(hold)
	reserved := applied
	defer func() { m.unreserveVolumes(reserved) }()
	golden, err := m.resolveGolden(ctx, key, o.Tenant)
	if err != nil {
		return nil, fmt.Errorf("resolve template: %w", err)
	}
	if o.RequirePromoted && !golden.promoted {
		golden.release()
		return nil, ErrUnknownTemplate
	}
	sb, err := m.provisionResolved(ctx, key, golden, o.CPUWeight)
	golden.release()
	if err != nil {
		return nil, err
	}
	if volumeErr := m.applyVolumes(ctx, sb, volumeSpecs, applied); volumeErr != nil {
		m.abortVolumeClaim(ctx, sb.VMName, &reserved)
		return nil, volumeErr
	}
	sb.TemplateDigest = golden.templateDigest
	sb.PolicySource = golden.source
	o.apply(sb)
	reserved = nil
	out, err := m.finalize(ctx, sb, o.TTL, golden.guestEnv, hold)
	if err == nil {
		if golden.dir != "" {
			m.counters.claimsClone.Add(1)
			m.counters.claimCloneLatency.observe(time.Since(start))
		} else {
			m.counters.claimsCold.Add(1)
			m.counters.claimColdLatency.observe(time.Since(start))
		}
	}
	return out, err
}

// ClaimDeadline authorizes a sandbox by token and returns its lease deadline.
func (m *Manager) ClaimDeadline(id, token string) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sb, ok := m.authed(id, token)
	if !ok {
		return time.Time{}, ErrUnknownSandbox
	}
	return sb.Deadline, nil
}

// Renew resets a claim's lease to ttl from now after authorizing cred, and reports the granted deadline.
func (m *Manager) Renew(ctx context.Context, id string, cred Cred, ttl time.Duration, onExpire types.ExpireAction) (time.Time, error) {
	unlock := sync.OnceFunc(m.recs.rlockRec(id))
	defer unlock()
	sb, ok := m.resolve(id, cred)
	if !ok {
		return time.Time{}, ErrUnknownSandbox
	}
	if !cred.Operator {
		if err := m.tenantRemoved(ctx, sb.Tenant); err != nil {
			return time.Time{}, err
		}
	}
	lease := clampTTL(ttl)
	m.mu.Lock()
	if err := archivable(sb.Key, m.hasVolumeHolds(sb), onExpire); err != nil {
		m.mu.Unlock()
		return time.Time{}, err
	}
	if err := m.servingErrLocked(sb); err != nil {
		m.mu.Unlock()
		return time.Time{}, err
	}
	// An archived claim's Deadline is a retention window, not a lease: a TTL over it schedules a purge
	if sb.ArchiveCk != "" || m.archivingLocked(sb) {
		m.mu.Unlock()
		return time.Time{}, ErrArchived
	}
	prev, prevLease, prevExpire, asleep := sb.Deadline, sb.LeaseSeconds, sb.OnExpire, sb.HibernateSnap != ""
	renewedAt := time.Now()
	sb.Deadline, sb.LeaseSeconds, sb.OnExpire = renewedAt.Add(lease), int(lease/time.Second), onExpire.Or(sb.OnExpire)
	deadline, js, rowed := sb.Deadline, m.store.set(sb), m.rowFollows(sb)
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.undoCommit(ctx, sb, func() bool { return sb.Deadline.Equal(deadline) }, func() {
			sb.Deadline, sb.LeaseSeconds, sb.OnExpire = prev, prevLease, prevExpire
			if asleep && sb.HibernateSnap == "" {
				m.renewWokenLeaseLocked(sb)
			}
		})
		return time.Time{}, fmt.Errorf("renew %s: persist claims: %w", id, err)
	}
	unlock()
	m.recordUsage(ctx, usage.Event{Time: renewedAt, Event: "renew", ID: id, Tenant: sb.Tenant, Deadline: deadline})
	if rowed {
		if err := m.rewriteArchiveRow(ctx, sb, false); err != nil {
			return time.Time{}, fmt.Errorf("renew %s: %w", id, err)
		}
	}
	return deadline, nil
}

// admitVolumes takes one claim's holds; a refusal on either check leaves nothing held.
func (m *Manager) admitVolumes(tenant string, volumes []resolvedVolume) ([]types.Volume, *claimHold, error) {
	applied := appliedVolumes(volumes)
	hold, err := m.admitClaim(tenant, volumes, applied)
	if err != nil {
		return nil, nil, err
	}
	if err := m.confirmVolumesClean(volumes); err != nil {
		m.unreserveVolumes(applied)
		m.dropHold(hold)
		return nil, nil, err
	}
	return applied, hold, nil
}

func (m *Manager) admitClaim(tenant string, volumes []resolvedVolume, applied []types.Volume) (*claimHold, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	hold, err := m.holdClaimsLocked(1, tenant)
	if err != nil {
		return nil, err
	}
	if err := m.catalog.checkResolvedLocked(volumes); err != nil {
		m.dropHoldLocked(hold)
		return nil, err
	}
	m.catalog.addHolders(applied, 1)
	return hold, nil
}

// Callers hold m.mu.
func (m *Manager) tenantDelta(tenant string, delta int) {
	if tenant == "" {
		return
	}
	if n := m.tenantLive[tenant] + delta; n > 0 {
		m.tenantLive[tenant] = n
	} else {
		delete(m.tenantLive, tenant)
	}
}

func (m *Manager) addClaimLocked(sb *types.Sandbox) {
	if m.archives != nil {
		if replicated := m.view.Load().poolReplicate[sb.PolicyKey()] > 0 || sb.HasReplica(); sb.Replicated != replicated {
			sb.Replicated = replicated
		}
	}
	m.claimed[sb.ID] = sb
	if sb.VMName != "" {
		m.claimedVMs[sb.VMName] = sb
	}
	m.tenantDelta(sb.Tenant, 1)
}

func (m *Manager) dropClaimLocked(sb *types.Sandbox) {
	delete(m.claimed, sb.ID)
	delete(m.reboots, sb)
	if m.claimedVMs[sb.VMName] == sb {
		delete(m.claimedVMs, sb.VMName)
	}
	m.tenantDelta(sb.Tenant, -1)
}

func (m *Manager) setVMNameLocked(sb *types.Sandbox, vmName string) {
	if m.claimedVMs[sb.VMName] == sb {
		delete(m.claimedVMs, sb.VMName)
	}
	sb.VMName = vmName
	if vmName != "" {
		m.claimedVMs[vmName] = sb
	}
}

// finalize stamps identity and persists the claim; a failed write destroys the VM.
func (m *Manager) finalize(ctx context.Context, sb *types.Sandbox, ttl time.Duration, inherited bool, hold *claimHold) (*types.Sandbox, error) {
	if err := m.finalizeBatch(ctx, []*types.Sandbox{sb}, ttl, "", inherited, hold); err != nil {
		return nil, err
	}
	return sb, nil
}

// finalizeBatch persists the batch as one write, all-or-nothing; one tenant per batch.
func (m *Manager) finalizeBatch(ctx context.Context, sbs []*types.Sandbox, ttl time.Duration, claimRefPrefix string, inherited bool, hold *claimHold) error {
	now, lease := time.Now(), clampTTL(ttl)
	for _, sb := range sbs {
		sb.ID, sb.Token = "sb_"+randHex(8), randHex(16)
		sb.ClaimedAt, sb.Deadline, sb.LeaseSeconds = now, now.Add(lease), int(lease/time.Second)
		if claimRefPrefix != "" {
			sb.ClaimRef = claimRefPrefix + sb.ID
		}
		sb.TouchAt(now)
	}
	view := m.view.Load()
	m.mu.Lock()
	for _, sb := range sbs {
		sb.Layer = types.LayerUnpooled
		if _, pooled := m.activePool(sb.PolicyKey()); pooled || view.out.HasPolicy(sb.PolicyKey()) {
			sb.Layer = types.LayerPooled
		}
	}
	m.mu.Unlock()
	err := m.checkInjects(view, sbs)
	if err == nil {
		err = m.deliverEnv(ctx, sbs, inherited)
	}
	if err == nil {
		m.assignTun(ctx, sbs)
	}
	m.mu.Lock()
	m.dropHoldLocked(hold)
	if err == nil {
		err = m.quotaErr(len(sbs), sbs[0].Tenant)
	}
	if err == nil && m.fencedReplicating(sbs[0].PolicyKey()) {
		err = errFencedReplicating
	}
	if err != nil {
		m.mu.Unlock()
		for _, sb := range sbs {
			m.releaseTun(ctx, sb.ID, sb.TunAddr)
			// The rw mount dirtied the journal, so the clean umount is still owed
			td := m.quiesceVolumes(ctx, sb)
			m.removeOrRetry(ctx, sb.VMName, "", td)
		}
		return err
	}
	for _, sb := range sbs {
		m.addClaimLocked(sb)
	}
	js := m.store.set(sbs...)
	m.mu.Unlock()
	if saveErr := m.store.commit(js); saveErr != nil {
		m.rollbackClaim(ctx, sbs, false)
		return fmt.Errorf("persist claim: %w", saveErr)
	}
	// The claim event follows the commit, so a claim that never committed is never billed
	for _, sb := range sbs {
		m.recordUsage(ctx, usage.Event{
			Event: "claim",
			ID:    sb.ID, VMName: sb.VMName,
			KeyHash: sb.Key.Hash(), Template: sb.Key.Template, Net: string(sb.Key.Net), Size: string(sb.Key.Size),
			Tenant: sb.Tenant, Deadline: sb.ClaimedAt.Add(lease),
			Volumes: types.VolumeNames(sb.Volumes), VolumesRW: types.VolumeRWNames(sb.Volumes),
		})
	}
	for _, sb := range sbs {
		armed, armErr := m.armIfRunning(ctx, sb)
		if armErr != nil {
			m.rollbackClaim(ctx, sbs, true)
			return fmt.Errorf("arm egress %s: %w", sb.ID, armErr)
		}
		if armed {
			m.disarmIfReleased(sb, false)
		}
	}
	return nil
}

func (m *Manager) armIfRunning(ctx context.Context, sb *types.Sandbox) (bool, error) {
	sb.Transition.Lock()
	defer sb.Transition.Unlock()
	m.mu.Lock()
	running := m.holdsLocked(sb) && runningShaped(sb)
	m.mu.Unlock()
	if !running {
		m.out.ClosePrebound(sb.VMName)
		return false, nil
	}
	return true, m.out.Arm(ctx, sb)
}

// rollbackClaim unwinds a claim batch: a NIC that cannot be locked is never handed out.
func (m *Manager) rollbackClaim(ctx context.Context, sbs []*types.Sandbox, billed bool) {
	m.mu.Lock()
	sbs = slices.DeleteFunc(slices.Clone(sbs), func(sb *types.Sandbox) bool { return !m.holdsLocked(sb) })
	ids := make([]string, len(sbs))
	holds := make([][]types.Volume, len(sbs))
	for i, sb := range sbs {
		holds[i] = m.cancelVolumeRun(sb)
		m.dropClaimLocked(sb)
		ids[i] = sb.ID
	}
	rb := m.store.del(ids...)
	m.mu.Unlock()
	m.store.recommit(ctx, rb)
	for _, sb := range sbs {
		if billed {
			m.recordUsage(ctx, usage.Event{Event: "release", ID: sb.ID, VMName: sb.VMName, Tenant: sb.Tenant})
		}
	}
	for i, sb := range sbs {
		m.releaseTun(ctx, sb.ID, sb.TunAddr)
		td := m.quiesceVolumes(ctx, sb)
		td.holds = holds[i]
		m.out.Disarm(sb.ID, m.removeOrRetry(ctx, sb.VMName, sb.ID, td))
	}
}

func (m *Manager) fencedReplicating(key types.PoolKey) bool {
	return m.archives != nil && m.view.Load().poolReplicate[key] > 0 && m.isFenced()
}

func (m *Manager) abortVolumeClaim(ctx context.Context, vmName string, reserved *[]types.Volume) {
	m.removeOrRetry(ctx, vmName, "", volumeTeardown{holds: *reserved})
	*reserved = nil
}

func (m *Manager) setIfLive(sb *types.Sandbox, mutate func()) (claimSnapshot, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.holdsLocked(sb) {
		return claimSnapshot{}, false
	}
	mutate()
	return m.store.set(sb), true
}

func (m *Manager) persistLimit[T comparable](ctx context.Context, id, name string, value T, field func(*types.Sandbox) *T) (*types.Sandbox, bool, error) {
	defer m.recs.lockRec(id)()
	m.mu.Lock()
	sb := m.claimed[id]
	switch {
	case sb == nil:
		m.mu.Unlock()
		return nil, false, ErrUnknownSandbox
	case m.pausedForMoveLocked(sb):
		m.mu.Unlock()
		return nil, false, ErrEvacuating
	}
	dst := field(sb)
	prev := *dst
	*dst = value
	rowed := m.rowRewriteDue(sb)
	js := m.store.set(sb)
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.undoCommit(ctx, sb, func() bool { return *dst == value }, func() { *dst = prev })
		return sb, false, fmt.Errorf("set %s %s: persist claims: %w", name, id, err)
	}
	return sb, rowed, nil
}

// undoCommit rolls back what a failed commit wrote; a concurrent write that landed keeps its own.
func (m *Manager) undoCommit(ctx context.Context, sb *types.Sandbox, mine func() bool, undo func()) bool {
	m.mu.Lock()
	var rb claimSnapshot
	undone := m.holdsLocked(sb) && mine()
	if undone {
		undo()
		rb = m.store.set(sb)
	}
	m.mu.Unlock()
	m.store.recommit(ctx, rb)
	return undone
}

func (m *Manager) commitIfLive(ctx context.Context, sb *types.Sandbox, mutate func()) (bool, error) {
	js, live := m.setIfLive(sb, mutate)
	if !live {
		return false, nil
	}
	return true, m.store.commitOrRecommit(ctx, js)
}

// admitOptions validates the key and options and admits the claim's volumes, which the caller unreserves until finalize.
func (m *Manager) admitOptions(ctx context.Context, key types.PoolKey, o ClaimOptions) ([]resolvedVolume, []types.Volume, *claimHold, error) {
	if err := m.validate(key); err != nil {
		return nil, nil, nil, err
	}
	if len(o.Volumes) > 0 {
		if err := m.refuseWindows(key.Template, "volumes"); err != nil {
			return nil, nil, nil, err
		}
	}
	if m.fencedReplicating(key) {
		return nil, nil, nil, errFencedReplicating
	}
	if err := archivable(key, len(o.Volumes) > 0, o.OnExpire); err != nil {
		return nil, nil, nil, err
	}
	if err := m.checkEnv(o.Env); err != nil {
		return nil, nil, nil, err
	}
	if o.CPUWeight != 0 {
		if err := m.checkCPUWeightSupport(ctx); err != nil {
			return nil, nil, nil, err
		}
	}
	volumeSpecs, err := m.resolveVolumes(ctx, o.Tenant, o.Volumes)
	if err != nil {
		return nil, nil, nil, err
	}
	applied, hold, err := m.admitVolumes(o.Tenant, volumeSpecs)
	return volumeSpecs, applied, hold, err
}

func clampTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return defaultTTL
	}
	return min(ttl, maxTTL)
}

func archivable(key types.PoolKey, volumes bool, onExpire types.ExpireAction) error {
	switch {
	case onExpire != types.ExpireArchive:
		return nil
	case key.Net == types.NetEgress:
		return ErrNoEgressHibernate
	case volumes:
		return ErrVolumeCapture
	default:
		return nil
	}
}

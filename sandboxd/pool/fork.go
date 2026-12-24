package pool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

// Fork clones a claimed sandbox into count children, each a fresh claim; all-or-nothing.
func (m *Manager) Fork(ctx context.Context, id string, cred Cred, count int, ttl time.Duration, onExpire types.ExpireAction, claimRefPrefix string) ([]*types.Sandbox, error) {
	sb, ok := m.resolve(id, cred)
	if !ok {
		return nil, ErrUnknownSandbox
	}
	if err := m.tenantRemoved(ctx, sb.Tenant); err != nil && (!cred.Operator || !errors.Is(err, ErrTenantRemoved)) {
		return nil, err
	}
	maxFork := m.view.Load().maxFork
	if count < 1 || count > maxFork {
		return nil, fmt.Errorf("%w: %d not in 1..%d", ErrBadCount, count, maxFork)
	}
	if !sb.Key.Capturable() {
		return nil, ErrNoEgressFork
	}
	hold, err := m.holdClaims(count, sb.Tenant)
	if err != nil {
		return nil, err
	}
	defer m.dropHold(hold)
	// A started fork must finish even if the caller hangs up.
	ctx = context.WithoutCancel(ctx)

	weight := m.cpuWeight(sb)
	children, inherited, err := m.forkClones(ctx, sb, count, weight)
	if err != nil {
		return nil, fmt.Errorf("fork %s: %w", sb.ID, err)
	}
	m.mu.Lock()
	parentExpire, parentVM, tunOff, tunProfile, limit := sb.OnExpire, sb.VMName, sb.TunOff, sb.TunProfile, sb.EgressLimit
	m.mu.Unlock()
	for _, c := range children {
		c.Tenant, c.EgressClass = sb.Tenant, sb.EgressClass
		c.PolicySource = sb.PolicySource
		c.NoEgress = sb.NoEgress
		c.TunOff, c.TunProfile, c.EgressLimit, c.CPUWeight = tunOff, tunProfile, limit, weight
		c.Metadata = sb.Metadata
		c.OnExpire = onExpire.Or(parentExpire)
	}
	if err := m.finalizeBatch(ctx, children, ttl, claimRefPrefix, inherited, hold); err != nil {
		return nil, fmt.Errorf("fork %s: %w", sb.ID, err)
	}
	m.counters.forks.Add(1)
	m.counters.claimsClone.Add(uint64(len(children)))
	ids := make([]string, len(children))
	for i, c := range children {
		ids[i] = c.ID
	}
	m.recordUsage(ctx, usage.Event{Event: "fork", ID: sb.ID, VMName: parentVM, Tenant: sb.Tenant, Children: ids})
	return children, nil
}

// forkClones clones a running source from a fresh snapshot, a hibernated one from an export; inherited reports a captured guest env file.
func (m *Manager) forkClones(ctx context.Context, sb *types.Sandbox, count, cpuWeight int) (children []*types.Sandbox, inherited bool, err error) {
	create, cleanup, probe, inherited, err := m.forkSource(ctx, sb, cpuWeight)
	if err != nil {
		return nil, false, err
	}
	defer cleanup()
	children, err = m.cloneBatch(ctx, count, sb.Key, create, probe)
	return children, inherited, err
}

// forkSource captures the fork source under the transition lock, against a racing hibernate.
func (m *Manager) forkSource(ctx context.Context, sb *types.Sandbox, cpuWeight int) (create vmProvisioner, cleanup func(), probe time.Duration, inherited bool, err error) {
	if err = m.lockTransition(sb); err != nil {
		return nil, nil, 0, false, err
	}
	defer sb.Transition.Unlock()
	if err = m.captureAllowed(sb); err != nil {
		return nil, nil, 0, false, err
	}
	if err = m.settleCapture(ctx, sb); err != nil {
		return nil, nil, 0, false, err
	}
	inherited = m.heldGuestEnv(sb)
	if sb.HibernateSnap == "" {
		snap, drop, snapErr := m.sourceSnap(ctx, sb)
		if snapErr != nil {
			return nil, nil, 0, false, snapErr
		}
		return func(name string) (types.VMRecord, error) { return m.eng.CloneSnap(ctx, snap, name, sb.Key, cpuWeight) },
			drop, claimProbeTimeout, inherited, nil
	}
	dir, err := os.MkdirTemp(m.dataDir, "fork-")
	if err != nil {
		return nil, nil, 0, false, err
	}
	if err = m.eng.SnapshotExport(ctx, sb.HibernateSnap, dir); err != nil {
		_ = os.RemoveAll(dir)
		return nil, nil, 0, false, err
	}
	return func(name string) (types.VMRecord, error) { return m.eng.Clone(ctx, dir, name, sb.Key, cpuWeight) },
		func() { _ = os.RemoveAll(dir) }, wakeProbeTimeout, inherited, nil
}

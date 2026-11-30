package pool

import (
	"fmt"
	"sync/atomic"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

type claimHold struct {
	n      int
	tenant string
	done   bool
}

// holdClaims takes n claim slots under every cap, so claims racing for the last slot fail before they spend a VM.
func (m *Manager) holdClaims(n int, tenant string) (*claimHold, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.holdClaimsLocked(n, tenant)
}

func (m *Manager) holdClaimsLocked(n int, tenant string) (*claimHold, error) {
	if err := m.quotaErr(n, tenant); err != nil {
		return nil, err
	}
	m.held += n
	if tenant != "" {
		m.heldTenants[tenant] += n
	}
	return &claimHold{n: n, tenant: tenant}, nil
}

func (m *Manager) dropHold(h *claimHold) {
	if h == nil || h.done {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropHoldLocked(h)
}

func (m *Manager) dropHoldLocked(h *claimHold) {
	if h == nil || h.done {
		return
	}
	h.done = true
	m.held -= h.n
	if h.tenant == "" {
		return
	}
	if left := m.heldTenants[h.tenant] - h.n; left > 0 {
		m.heldTenants[h.tenant] = left
	} else {
		delete(m.heldTenants, h.tenant)
	}
}

// Callers hold m.mu.
func (m *Manager) quotaErr(extra int, tenant string) error {
	if m.cordoned {
		return fmt.Errorf("%w: node cordoned", ErrQuota)
	}
	return m.capacityErr(extra, tenant)
}

// capacityErr is quotaErr less the cordon, which admits moves in; callers hold m.mu.
func (m *Manager) capacityErr(extra int, tenant string) error {
	if m.draining {
		return fmt.Errorf("%w: node draining", ErrQuota)
	}
	if err := m.pressure.diskErr(); err != nil {
		return err
	}
	if err := m.pressure.memoryErr(); err != nil {
		return err
	}
	if limit, live := m.view.Load().maxClaims, len(m.claimed)+len(m.incoming)+m.held; limit > 0 && live+extra > limit {
		return fmt.Errorf("%w: %d live claims, cap %d", ErrQuota, live, limit)
	}
	if err := m.runningErr(extra); err != nil {
		return err
	}
	if tenant == "" {
		return nil
	}
	r, _ := m.tenants.Peek(tenant)
	limit := r.MaxClaims
	if limit <= 0 {
		return nil
	}
	live := m.tenantLive[tenant] + m.incomingOf(tenant) + m.heldTenants[tenant]
	if live+extra > limit {
		return fmt.Errorf("%w: tenant %s at %d live claims, cap %d", ErrQuota, tenant, live, limit)
	}
	return nil
}

// Callers hold m.mu.
func (m *Manager) runningErr(extra int) error {
	limit := m.view.Load().maxRunning
	if limit == 0 {
		return nil
	}
	if running := m.store.runningCount() + len(m.incoming) + m.held; running+extra > limit {
		return fmt.Errorf("%w: %d running claims, cap %d", ErrQuota, running, limit)
	}
	return nil
}

// beginWake admits a wake and counts it as running until endWake; memoryGated lets memory_limit refuse it, and the caller holds sb.Transition.
func (m *Manager) beginWake(sb *types.Sandbox, memoryGated bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	heldErr := m.heldErrLocked(sb)
	switch {
	case heldErr != nil:
		return heldErr
	case sb.Failed == "" && m.evacuatingLocked(sb.ID):
		return ErrEvacuating
	}
	if refused, err := m.wakeRoomErrLocked(memoryGated); err != nil {
		refused.Add(1)
		return err
	}
	sb.Waking = true
	m.store.recount(sb)
	return nil
}

// wakeRoomErrLocked refuses a wake this node has no room for and names the counter of the limit that refused it; memory gates only a wake a peer can adopt, and callers hold m.mu.
func (m *Manager) wakeRoomErrLocked(memoryGated bool) (*atomic.Uint64, error) {
	if err := m.pressure.diskErr(); err != nil {
		return &m.counters.wakesRefusedDisk, err
	}
	if memoryGated && m.archives != nil && m.pressure.memoryLow.Load() {
		return &m.counters.wakesRefusedMemory, errMemoryLow
	}
	if err := m.runningErr(1); err != nil {
		return &m.counters.wakesRefusedRunning, err
	}
	return nil, nil
}

func (m *Manager) endWake(sb *types.Sandbox) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sb.Waking = false
	m.store.recount(sb)
}

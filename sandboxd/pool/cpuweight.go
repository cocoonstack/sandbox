package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

// SetCPUWeight replaces a claim's CPU weight without waking a hibernated or archived claim; zero restores the engine's default.
func (m *Manager) SetCPUWeight(ctx context.Context, id string, weight int) error {
	if err := m.checkCPUWeightSupport(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	sb := m.claimed[id]
	switch {
	case sb == nil:
		m.mu.Unlock()
		return ErrUnknownSandbox
	case m.pausedForMoveLocked(sb):
		m.mu.Unlock()
		return ErrEvacuating
	}
	prev := sb.CPUWeight
	sb.CPUWeight = weight
	rowed := m.rowRewriteDue(sb)
	js := m.store.set(sb)
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.undoCommit(ctx, sb, func() bool { return sb.CPUWeight == weight }, func() { sb.CPUWeight = prev })
		return fmt.Errorf("set cpu weight %s: persist claims: %w", id, err)
	}
	if rowed {
		if err := m.rewriteArchiveRow(ctx, sb, false); err != nil {
			return fmt.Errorf("set cpu weight %s: %w", id, err)
		}
	}
	if err := m.applyCPUWeight(ctx, sb); err != nil {
		return fmt.Errorf("set cpu weight %s: %w", id, err)
	}
	return nil
}

func (m *Manager) checkCPUWeightSupport(ctx context.Context) error {
	if err := m.eng.CheckCPUWeightSupport(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrNoCPUWeight, err)
	}
	return nil
}

func (m *Manager) cpuWeight(sb *types.Sandbox) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sb.CPUWeight
}

// applyCPUWeight reads the record under sb.Transition, so the last call applies the last committed weight; an archived claim takes it at its wake.
func (m *Manager) applyCPUWeight(ctx context.Context, sb *types.Sandbox) error {
	sb.Transition.Lock()
	defer sb.Transition.Unlock()
	m.mu.Lock()
	heldErr, vmName, weight := m.heldErrLocked(sb), sb.VMName, sb.CPUWeight
	m.mu.Unlock()
	if heldErr != nil || vmName == "" {
		return heldErr
	}
	return m.eng.SetCPUWeight(ctx, vmName, weight)
}

func (m *Manager) settleCPUWeight(ctx context.Context, sb *types.Sandbox) {
	if err := m.applyCPUWeight(ctx, sb); err != nil && !errors.Is(err, ErrUnknownSandbox) {
		log.WithFunc("pool.settleCPUWeight").Warnf(ctx, "set cpu weight %s: %v; the next vm list retries it", sb.ID, err)
	}
}

// settleCPUWeights retries a weight a warm claim's VM never took; a claim without one is left as it is.
func (m *Manager) settleCPUWeights(ctx context.Context, vms []types.VMRecord) *sync.WaitGroup {
	var off []*types.Sandbox
	m.mu.Lock()
	for _, vm := range vms {
		sb := m.claimedVMs[vm.Config.Name]
		if sb != nil && sb.CPUWeight != 0 && sb.CPUWeight != vm.Config.CPUWeight && m.vmSettledLocked(sb) {
			off = append(off, sb)
		}
	}
	m.mu.Unlock()
	return m.runBounded(ctx, len(off), func(ctx context.Context, i int) { m.settleCPUWeight(ctx, off[i]) })
}

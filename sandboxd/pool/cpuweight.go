package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

// SetCPUWeight replaces a claim's CPU weight without waking a hibernated or archived claim; zero restores the engine's default. A journaled weight reaches the VM even when the caller hangs up.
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
	sb.CPUWeight, sb.CPUWeightPending = weight, true
	rowed := m.rowRewriteDue(sb)
	js := m.store.set(sb)
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.undoCommit(ctx, sb, func() bool { return sb.CPUWeight == weight }, func() { sb.CPUWeight, sb.CPUWeightPending = prev, true })
		return fmt.Errorf("set cpu weight %s: persist claims: %w", id, err)
	}
	var rowErr error
	if rowed {
		rowErr = m.rewriteArchiveRow(ctx, sb, false)
	}
	if err := errors.Join(rowErr, m.applyCPUWeight(context.WithoutCancel(ctx), id, true)); err != nil {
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

// applyCPUWeight never holds sb.Transition during the engine call, so it starts again when the record changed meanwhile; without wait a busy claim is left to the next vm list.
func (m *Manager) applyCPUWeight(ctx context.Context, id string, wait bool) error {
	for {
		sb, ok := m.byID(id)
		switch {
		case !ok:
			return ErrUnknownSandbox
		case wait:
			sb.Transition.Lock()
		case !sb.Transition.TryLock():
			return nil
		}
		m.mu.Lock()
		held, vmName, weight := m.holdsLocked(sb), sb.VMName, sb.CPUWeight
		m.mu.Unlock()
		sb.Transition.Unlock()
		if !held {
			continue
		}
		var err error
		if vmName != "" {
			err = m.eng.SetCPUWeight(ctx, vmName, weight)
		}
		m.mu.Lock()
		settled := m.holdsLocked(sb) && sb.VMName == vmName && sb.CPUWeight == weight
		if settled {
			sb.CPUWeightPending = err != nil
		}
		m.mu.Unlock()
		if settled {
			return err
		}
	}
}

func (m *Manager) settleCPUWeight(ctx context.Context, id string, wait bool) {
	if err := m.applyCPUWeight(ctx, id, wait); err != nil && !errors.Is(err, ErrUnknownSandbox) {
		log.WithFunc("pool.settleCPUWeight").Warnf(ctx, "set cpu weight %s: %v; the next vm list retries it", id, err)
	}
}

// settleCPUWeights retries a weight a claim's VM never took; a claim that has none and none pending is left as it is.
func (m *Manager) settleCPUWeights(ctx context.Context, vms []types.VMRecord) *sync.WaitGroup {
	var off []string
	m.mu.Lock()
	for _, vm := range vms {
		sb := m.claimedVMs[vm.Config.Name]
		if sb != nil && m.vmSettledLocked(sb) && (sb.CPUWeightPending || sb.CPUWeight != 0 && sb.CPUWeight != vm.Config.CPUWeight) {
			sb.CPUWeightPending = true
			off = append(off, sb.ID)
		}
	}
	m.mu.Unlock()
	return m.runBounded(ctx, len(off), func(ctx context.Context, i int) { m.settleCPUWeight(ctx, off[i], false) })
}

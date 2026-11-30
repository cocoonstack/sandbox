package pool

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

// Release destroys a claimed sandbox after authorizing cred.
func (m *Manager) Release(ctx context.Context, id string, cred Cred) error {
	release := m.releaseResolved
	if m.archives != nil {
		release = m.releaseRowed
	}
	for {
		sb, ok := m.resolve(id, cred)
		if !ok {
			return ErrUnknownSandbox
		}
		if err := release(ctx, id, sb); !errors.Is(err, ErrReplaced) {
			return err
		}
	}
}

func (m *Manager) releaseRowed(ctx context.Context, id string, sb *types.Sandbox) error {
	if err := m.lockTransition(sb); err != nil {
		return err
	}
	defer sb.Transition.Unlock()
	if err := m.resolveIntent(context.WithoutCancel(ctx), sb); err != nil {
		return err
	}
	replica := m.replicaOf(sb)
	consumed, err := m.consumeArchive(ctx, sb)
	if err != nil {
		return err
	}
	if err = m.releaseResolved(ctx, id, sb); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	m.dropTombstone(ctx, id, consumed)
	if replica != "" {
		m.deleteOrphanArchiveCk(ctx, replica)
	}
	return nil
}

// releaseResolved re-checks under m.mu that sb is still the live claim: no double teardown.
func (m *Manager) releaseResolved(ctx context.Context, id string, sb *types.Sandbox) error {
	var marked string
	m.mu.Lock()
	for {
		if err := m.heldErrLocked(sb); err != nil {
			m.mu.Unlock()
			return err
		}
		if m.midMoveLocked(sb) {
			m.mu.Unlock()
			return ErrEvacuating
		}
		ck := sb.ArchiveCk
		if ck == "" || ck == marked {
			break
		}
		m.mu.Unlock()
		if markErr := m.ckMarks.mark(ck); markErr != nil {
			return fmt.Errorf("release %s: track archive checkpoint: %w", id, markErr)
		}
		marked = ck
		m.mu.Lock()
	}
	volumeHolds := m.cancelVolumeRun(sb)
	snap, ck, vmName, tunAddr := sb.HibernateSnap, sb.ArchiveCk, sb.VMName, sb.TunAddr
	if ck != "" {
		m.pendingCks[ck] = struct{}{}
	}
	m.dropClaimLocked(sb)
	js := m.store.del(id)
	m.mu.Unlock()
	if saveErr := m.store.commit(js); saveErr != nil {
		m.mu.Lock()
		m.addClaimLocked(sb)
		m.restoreVolumeHolds(sb, volumeHolds)
		delete(m.pendingCks, ck)
		rb := m.store.set(sb)
		m.mu.Unlock()
		logger := log.WithFunc("pool.releaseResolved")
		m.clearMark(ctx, ck)
		m.store.recommit(ctx, rb)
		m.rebootArmed(ctx, sb)
		logger.Errorf(ctx, saveErr, "persist release of %s", id)
		return fmt.Errorf("release %s: %w", id, saveErr)
	}
	m.counters.releases.Add(1)
	m.recordUsage(ctx, usage.Event{Event: "release", ID: id, VMName: vmName, Tenant: sb.Tenant})
	// Cleanup must survive the caller hanging up; the claim is already dropped.
	ctx = context.WithoutCancel(ctx)
	m.releaseTun(ctx, id, tunAddr)
	if ck != "" {
		m.purgeArchiveCk(ctx, id, ck, sb.Tenant)
		m.untrack(m.pendingCks, ck)
	}
	td := m.quiesceVolumes(ctx, sb)
	td.holds = volumeHolds
	var err error
	removed := vmName == ""
	delay := m.view.Load().releaseDelay
	switch {
	case removed:
		m.finishVolumeTeardown(ctx, td)
	case delay > 0:
		m.queueRemoval(vmName, id, "", td, time.Now().Add(delay))
	default:
		if removed = m.removeOrRetry(ctx, vmName, id, td); !removed {
			err = fmt.Errorf("vm %s survived removal", vmName)
		}
	}
	m.out.Disarm(id, removed)
	m.dropSnapAfterTransition(ctx, sb, snap)
	return err
}

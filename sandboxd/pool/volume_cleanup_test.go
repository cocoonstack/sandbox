package pool

import (
	"errors"
	"sync"
	"testing"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestDispatchedCleanupRetainsCatalogReference(t *testing.T) {
	base := newFakeEngine()
	m := newVolumeManager(t, base, nil)
	mustRegisterVolume(t, m, "data", types.VolumeRegistration{Path: writeVolumeImage(t, "runtime", "bytes")})
	sb := mustProvision(t, m, testKey, ClaimOptions{Volumes: []types.Volume{{Name: "data"}}})
	base.removeErrFor = sb.VMName
	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
		t.Fatal("expected survivor")
	}
	wg := dispatchBlocked(t, m)
	err := m.UnregisterVolume(t.Context(), "data")
	unblock(m, wg)
	if !errors.Is(err, ErrVolumeRegistrationConflict) {
		t.Fatalf("dispatched cleanup lost guard: %v", err)
	}
	base.removeErrFor = ""
	m.retryRemovals(t.Context()).Wait()
	mustUnregisterVolume(t, m, "data")
}

func TestOwnershipTransferReleasesRunningVolumeHoldAfterRemoval(t *testing.T) {
	base := newFakeEngine()
	m := newVolumeManager(t, base, nil)
	mustRegisterVolume(t, m, "data", types.VolumeRegistration{Path: writeVolumeImage(t, "runtime", "bytes"), Writable: true})
	sb := mustProvision(t, m, testKey, ClaimOptions{Volumes: []types.Volume{{Name: "data"}}})
	writer := ClaimOptions{Volumes: []types.Volume{{Name: "data", Mode: types.VolumeModeRW}}}
	base.removeErrFor = sb.VMName
	m.dropAdopted(t.Context(), sb)
	if _, err := m.ClaimProvision(t.Context(), testKey, writer); !errors.Is(err, ErrVolumeBusy) {
		t.Fatalf("writer beside surviving VM: %v", err)
	}
	base.removeErrFor = ""
	m.retryRemovals(t.Context()).Wait()
	if err := m.UnregisterVolume(t.Context(), "data"); err != nil {
		t.Fatalf("unregister after transferred VM removal: %v", err)
	}
}

func dispatchBlocked(t *testing.T, m *Manager) *sync.WaitGroup {
	t.Helper()
	for range cap(m.maintSem) {
		m.maintSem <- struct{}{}
	}
	wg := m.retryRemovals(t.Context())
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.pendingRemovals) != 0 {
		t.Fatal("cleanup was not dispatched")
	}
	return wg
}

func unblock(m *Manager, wg *sync.WaitGroup) {
	for range cap(m.maintSem) {
		<-m.maintSem
	}
	wg.Wait()
}

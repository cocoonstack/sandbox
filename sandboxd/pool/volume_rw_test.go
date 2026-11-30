package pool

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestLiveWritableDetachRequiresCleanEvidence(t *testing.T) {
	for _, tt := range []struct {
		name    string
		unclean bool
	}{
		{"clean unmount", false},
		{"unclean unmount", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			base := newFakeEngine()
			catalog := liveCatalog(t)
			m := newVolumeManager(t, base, catalog)
			base.detachUnclean = tt.unclean
			sb := mustClaim(t, m, testKey)
			if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{{Name: "data", Mode: types.VolumeModeRW}}); err != nil {
				t.Fatalf("SetVolumes: %v", err)
			}
			path := catalog[0].Path
			if !volumeDirty(path) || !base.attachDirty["data"] {
				t.Fatal("writer was attached before dirty marker")
			}
			if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{}); err != nil {
				t.Fatalf("SetVolumes: %v", err)
			}
			if volumeDirty(path) != tt.unclean {
				t.Fatalf("marker disagrees with clean evidence: unclean=%t dirty=%t", tt.unclean, volumeDirty(path))
			}
			_, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "data"}}})
			if !tt.unclean && err != nil || tt.unclean && !errors.Is(err, ErrVolumeNeedsRecovery) {
				t.Fatalf("reader admission after detach: %v", err)
			}
		})
	}
}

func TestLiveWritableFailedHostDetachKeepsMarkerAndHold(t *testing.T) {
	eng := newFakeEngine()
	catalog := liveCatalog(t)
	m := newVolumeManager(t, eng, catalog)
	sb := mustClaim(t, m, testKey)
	if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{{Name: "data", Mode: types.VolumeModeRW}}); err != nil {
		t.Fatalf("SetVolumes: %v", err)
	}
	eng.detachVolumeErr = errors.New("host removal uncertain")
	if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{}); err == nil {
		t.Fatal("failed host detach reported success")
	}
	if !volumeDirty(catalog[0].Path) || volumeHoldersOf(m, "data").writers != 1 {
		t.Fatal("failed host detach lost dirty marker or writer")
	}
	if _, err := m.Checkpoint(t.Context(), sb.ID, Cred{Token: sb.Token}, "uncertain", ""); !errors.Is(err, ErrVolumeCapture) {
		t.Fatalf("capture after uncertain detach: %v", err)
	}
	eng.detachVolumeErr = nil
	eng.detachUnclean = true
	if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{}); err != nil {
		t.Fatalf("SetVolumes: %v", err)
	}
	if !volumeDirty(catalog[0].Path) {
		t.Fatal("absent-device retry invented clean evidence")
	}
}

func TestLiveWritableUncertainAdditionClearsOnlyAfterDetach(t *testing.T) {
	eng := newFakeEngine()
	catalog := liveCatalog(t)
	m := newVolumeManager(t, eng, catalog)
	sb := mustClaim(t, m, testKey)
	eng.mountVolumeErr = errors.New("mount response lost")
	if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{{Name: "data", Mode: types.VolumeModeRW}}); err == nil {
		t.Fatal("expected unknown mount result")
	}
	if len(sb.Volumes) != 0 || len(sb.VolumesWant) != 1 || !volumeDirty(catalog[0].Path) {
		t.Fatal("pending writable attachment lost intent or marker")
	}
	eng.mountVolumeErr = nil
	if _, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{}); err != nil {
		t.Fatalf("SetVolumes: %v", err)
	}
	if volumeDirty(catalog[0].Path) || volumeHoldersOf(m, "data") != (volumeHolders{}) {
		t.Fatal("uncertain addition cleanup retained marker or hold")
	}
}

func TestWritableClaimMarksDirtyBeforeAttachAndClearsOnRelease(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	eng := newFakeEngine()
	eng.dirtyPaths = []string{path}
	m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})

	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}
	want := []types.Volume{{Name: "scratch", Mount: "/volumes/scratch", Mode: types.VolumeModeRW}}
	if !slices.Equal(sb.Volumes, want) {
		t.Errorf("applied volumes=%v, want %v", sb.Volumes, want)
	}
	if !eng.dirtyAtAttach("scratch") {
		t.Error("attach ran before the dirty marker was durable")
	}
	if specs := eng.volumeSpecs; len(specs) != 1 || !specs[0].RW {
		t.Errorf("attached specs=%+v, want one writable disk", specs)
	}
	if !slices.Equal(eng.volumeMounts, want) {
		t.Errorf("mounts=%v, want %v", eng.volumeMounts, want)
	}
	if !volumeDirty(path) {
		t.Error("live writable claim left no dirty marker")
	}

	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if volumeDirty(path) {
		t.Error("clean release left the image dirty")
	}
	if seen := eng.opsAtRemoval(sb.VMName); !slices.Contains(seen, "umount:/volumes/scratch") {
		t.Errorf("ops at removal=%v, want the unmount already done", seen)
	}
	if seen := eng.dirtyAtRemoval(sb.VMName); !slices.Contains(seen, path) {
		t.Errorf("markers at removal=%v, want the image still marked until the VM is gone", seen)
	}
	if got := eng.syncCount(); got != 0 {
		t.Errorf("guest syncs=%d, want none when every unmount succeeded", got)
	}
	if holders := volumeHoldersOf(m, "scratch"); holders != (volumeHolders{}) {
		t.Errorf("registry after release=%+v, want empty", holders)
	}
}

func TestReleaseKeepsMarkerAfterUncleanUnmount(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	eng := newFakeEngine()
	m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}
	eng.detachUnclean = true
	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if !volumeDirty(path) {
		t.Error("release cleared the marker after an unclean unmount")
	}
}

func TestClaimRejectsWriteOnReadOnlyEntry(t *testing.T) {
	readOnly := writeVolumeImage(t, "data.img", "data")
	writable := writeVolumeImage(t, "scratch.img", "scratch")
	eng := newFakeEngine()
	m := newVolumeManager(t, eng, []config.VolumeSpec{
		{Name: "data", Path: readOnly},
		{Name: "scratch", Path: writable, Writable: true},
	})

	_, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "data", Mode: types.VolumeModeRW}}})
	if !errors.Is(err, ErrBadVolume) || !strings.Contains(err.Error(), "not writable") {
		t.Errorf("error=%v, want a not-writable ErrBadVolume", err)
	}
	if ops := eng.volumeOpsLog(); len(ops) != 0 {
		t.Errorf("rejected claim ran %v", ops)
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch"}}}); err != nil {
		t.Errorf("read-only claim of a writable entry: %v", err)
	}
	if volumeDirty(writable) {
		t.Error("read-only claim marked the image dirty")
	}
}

func TestDirtyVolumeBlocksReadersUntilWriterRecovers(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	if err := markVolumeDirty(path); err != nil {
		t.Fatalf("mark dirty: %v", err)
	}
	eng := newFakeEngine()
	m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
	readOnly := []types.Volume{{Name: "scratch"}}

	_, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: readOnly})
	if !errors.Is(err, ErrVolumeNeedsRecovery) {
		t.Errorf("read-only claim of a dirty image: %v, want ErrVolumeNeedsRecovery", err)
	}
	if ops := eng.volumeOpsLog(); len(ops) != 0 {
		t.Errorf("refused claim ran %v", ops)
	}
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}})
	if err != nil {
		t.Fatalf("writable recovery claim: %v", err)
	}
	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: readOnly}); err != nil {
		t.Errorf("read-only claim after recovery: %v", err)
	}
}

func TestDirtyVolumeRefusesWarmClaimBeforeTakingAVM(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	if err := markVolumeDirty(path); err != nil {
		t.Fatalf("mark dirty: %v", err)
	}
	eng := newFakeEngine()
	m := newVolumePoolManager(t, eng, t.TempDir(), []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
	warm := &types.Sandbox{VMName: "sbx-warm", Key: testKey, VsockSocket: "/vsock/warm"}
	m.pools[testKey].warm = append(m.pools[testKey].warm, warm)

	_, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch"}}})
	if !errors.Is(err, ErrVolumeNeedsRecovery) {
		t.Fatalf("read-only warm claim of a dirty image: %v, want ErrVolumeNeedsRecovery", err)
	}
	m.mu.Lock()
	warmLeft := len(m.pools[testKey].warm)
	m.mu.Unlock()
	if warmLeft != 1 || eng.removed(warm.VMName) {
		t.Errorf("warm pool has %d VMs and removes=%v, want the warm VM untouched", warmLeft, eng.removedNames())
	}
	if holders := volumeHoldersOf(m, "scratch"); holders != (volumeHolders{}) {
		t.Errorf("registry after the refusal=%+v, want empty", holders)
	}
}

func TestConfirmVolumesCleanCatchesMarkerAfterAdmission(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	m := newVolumeManager(t, newFakeEngine(), []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
	readOnly := []types.Volume{{Name: "scratch"}}

	resolved, err := m.resolveVolumes(t.Context(), "", readOnly)
	if err != nil {
		t.Fatalf("resolveVolumes: %v", err)
	}
	if markErr := markVolumeDirty(path); markErr != nil {
		t.Fatalf("mark dirty: %v", markErr)
	}
	hold, reserveErr := m.admitClaim("", resolved, appliedVolumes(resolved))
	if reserveErr != nil {
		t.Fatalf("admit before the dirty re-check: %v", reserveErr)
	}
	m.dropHold(hold)

	if cleanErr := m.confirmVolumesClean(resolved); !errors.Is(cleanErr, ErrVolumeNeedsRecovery) {
		t.Errorf("reader over a marker that landed after resolve: %v, want ErrVolumeNeedsRecovery", cleanErr)
	}
	m.unreserveVolumes(appliedVolumes(resolved))

	writable, err := m.resolveVolumes(t.Context(), "", []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}})
	if err != nil {
		t.Fatalf("resolveVolumes writable: %v", err)
	}
	if cleanErr := m.confirmVolumesClean(writable); cleanErr != nil {
		t.Errorf("writable recovery claim over a dirty image: %v, want it admitted", cleanErr)
	}
}

func TestVolumeAdmissionMatrix(t *testing.T) {
	for _, tt := range []struct {
		name          string
		first, second string
		wantErr       error
	}{
		{"writer excludes writer", types.VolumeModeRW, types.VolumeModeRW, ErrVolumeBusy},
		{"writer excludes reader", types.VolumeModeRW, "", ErrVolumeBusy},
		{"reader excludes writer", "", types.VolumeModeRW, ErrVolumeBusy},
		{"readers share", "", "", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeVolumeImage(t, "scratch.img", "data")
			eng := newFakeEngine()
			m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
			second := []types.Volume{{Name: "scratch", Mode: tt.second}}

			first, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch", Mode: tt.first}}})
			if err != nil {
				t.Fatalf("first claim: %v", err)
			}
			before := eng.volumeOpsLog()
			_, err = m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: second})
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("concurrent read-only claim: %v", err)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("second claim: %v, want %v", err, tt.wantErr)
			}
			if ops := eng.volumeOpsLog(); !slices.Equal(ops, before) {
				t.Errorf("refused claim ran %v, want nothing past %v", ops, before)
			}
			if err := m.Release(t.Context(), first.ID, Cred{Token: first.Token}); err != nil {
				t.Fatalf("release first: %v", err)
			}
			if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: second}); err != nil {
				t.Errorf("claim after release: %v", err)
			}
		})
	}
}

func TestVolumeAdmissionRefusalHoldsNothing(t *testing.T) {
	held := writeVolumeImage(t, "held.img", "held")
	free := writeVolumeImage(t, "free.img", "free")
	eng := newFakeEngine()
	m := newVolumeManager(t, eng, []config.VolumeSpec{
		{Name: "held", Path: held, Writable: true},
		{Name: "free", Path: free, Writable: true},
	})
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "held", Mode: types.VolumeModeRW}}}); err != nil {
		t.Fatalf("first claim: %v", err)
	}

	_, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{
		{Name: "free", Mode: types.VolumeModeRW},
		{Name: "held", Mode: types.VolumeModeRW},
	}})

	if !errors.Is(err, ErrVolumeBusy) {
		t.Fatalf("mixed claim: %v, want ErrVolumeBusy", err)
	}
	if holders := volumeHoldersOf(m, "free"); holders != (volumeHolders{}) {
		t.Errorf("registry for the free name=%+v, want empty", holders)
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "free", Mode: types.VolumeModeRW}}}); err != nil {
		t.Errorf("claim of the free name after a refusal: %v", err)
	}
}

func TestVolumeAdmissionReleasedAfterSetupFailure(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	eng := newFakeEngine()
	eng.mountVolumeErr = errors.New("mount failed")
	m := newVolumePoolManager(t, eng, t.TempDir(), []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
	writable := []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}

	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: writable}); err == nil {
		t.Fatal("ClaimProvision succeeded")
	}
	if ops := eng.volumeOpsLog(); slices.ContainsFunc(ops, func(op string) bool { return strings.HasPrefix(op, "umount:") }) {
		t.Errorf("setup failure quiesced a claim that was never handed out: %v", ops)
	}
	if !volumeDirty(path) {
		t.Error("setup failure cleared the dirty marker")
	}
	if _, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{Volumes: writable}); !errors.Is(err, ErrNoWarm) {
		t.Fatalf("warm claim after a failed setup: %v, want ErrNoWarm", err)
	}
	eng.mountVolumeErr = nil
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: writable}); err != nil {
		t.Errorf("claim after a failed setup: %v", err)
	}
}

func TestRollbackQuiescesWritableVolumesBeforeRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := writeVolumeImage(t, "scratch.img", "data")
		eng := newFakeEngine()
		eng.vms["sbx-rw"] = "/vsock/rw"
		m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
		if err := markVolumeDirty(path); err != nil {
			t.Fatalf("mark dirty: %v", err)
		}
		sb := &types.Sandbox{
			ID: "sb_rw", VMName: "sbx-rw", Key: testKey, VsockSocket: "/vsock/rw",
			Volumes: []types.Volume{{Name: "scratch", Mount: "/volumes/scratch", Mode: types.VolumeModeRW}},
		}
		eng.volumeMounts = sb.Volumes
		m.mu.Lock()
		m.addClaimLocked(sb)
		m.catalog.addHolders(sb.Volumes, 1)
		m.mu.Unlock()

		m.rollbackClaim(t.Context(), []*types.Sandbox{sb}, false)
		waitFor(t, m.store.synced)

		if seen := eng.opsAtRemoval(sb.VMName); !slices.Contains(seen, "umount:/volumes/scratch") {
			t.Errorf("ops at removal=%v, want the unmount already done", seen)
		}
		if volumeDirty(path) {
			t.Error("rollback left the image dirty after a clean unmount")
		}
		if holders := volumeHoldersOf(m, "scratch"); holders != (volumeHolders{}) {
			t.Errorf("registry after rollback=%+v, want empty", holders)
		}
	})
}

func TestReapQuiescesWritableVolumesBeforeRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := writeVolumeImage(t, "scratch.img", "data")
		eng := newFakeEngine()
		m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
		sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{TTL: time.Hour, Volumes: []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}})
		if err != nil {
			t.Fatalf("ClaimProvision: %v", err)
		}
		expire(m, sb)

		m.reapOnce(t.Context())
		waitFor(t, func() bool { return volumeHoldersOf(m, "scratch") == volumeHolders{} })

		if seen := eng.opsAtRemoval(sb.VMName); !slices.Contains(seen, "umount:/volumes/scratch") {
			t.Errorf("ops at removal=%v, want the unmount already done", seen)
		}
		if volumeDirty(path) {
			t.Error("reap left the image dirty after a clean unmount")
		}
	})
}

func TestQuiesceFailureSyncsOnceAndKeepsMarkers(t *testing.T) {
	first := writeVolumeImage(t, "first.img", "first")
	second := writeVolumeImage(t, "second.img", "second")
	eng := newFakeEngine()
	eng.unmountVolumeErr = errors.New("umount: target is busy")
	m := newVolumeManager(t, eng, []config.VolumeSpec{
		{Name: "first", Path: first, Writable: true},
		{Name: "second", Path: second, Writable: true},
	})
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{
		{Name: "first", Mode: types.VolumeModeRW},
		{Name: "second", Mode: types.VolumeModeRW},
	}})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}

	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if got := eng.syncCount(); got != 1 {
		t.Errorf("guest syncs=%d, want exactly one fallback for the whole quiesce", got)
	}
	if got := eng.unmountCount(); got != 2 {
		t.Errorf("unmounts=%d, want both tried past a busy mount", got)
	}
	if !volumeDirty(first) || !volumeDirty(second) {
		t.Error("failed unmounts cleared a dirty marker")
	}
	for _, name := range []string{"first", "second"} {
		if holders := volumeHoldersOf(m, name); holders != (volumeHolders{}) {
			t.Errorf("registry for %s after a failed unmount=%+v, want empty", name, holders)
		}
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "first"}}}); !errors.Is(err, ErrVolumeNeedsRecovery) {
		t.Errorf("read-only claim after a failed unmount: %v, want ErrVolumeNeedsRecovery", err)
	}
}

func TestReleaseSkipsTheRemainingUnmountsOfAWedgedGuest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, base, sb, paths := claimTwoWritableVolumes(t)
		eng := &stallingUnmountEngine{fakeEngine: base, firstStall: 2 * volumeMutationTimeout}
		m.eng = eng
		start := time.Now()

		if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Fatalf("Release: %v", err)
		}

		if len(eng.deadlines) != 1 {
			t.Errorf("unmount calls %d, want 1: a wedged guest skips the rest", len(eng.deadlines))
		}
		if wall := time.Since(start); wall != volumeMutationTimeout {
			t.Errorf("release waited %v, want %v", wall, volumeMutationTimeout)
		}
		if got := base.syncCount(); got != 1 {
			t.Errorf("guest syncs %d, want the fallback once", got)
		}
		for _, path := range paths {
			if !volumeDirty(path) {
				t.Errorf("marker of %s cleared without a clean unmount", path)
			}
		}
	})
}

func TestReleaseSkipsTheRemainingUnmountsWhenTheGuestDialTimesOut(t *testing.T) {
	m, eng, sb, paths := claimTwoWritableVolumes(t)
	eng.unmountVolumeErr = context.DeadlineExceeded

	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if got := eng.unmountCount(); got != 1 {
		t.Errorf("unmount calls %d, want 1: a dial that times out inside the budget is a wedged guest too", got)
	}
	if got := eng.syncCount(); got != 1 {
		t.Errorf("guest syncs %d, want the fallback once", got)
	}
	for _, path := range paths {
		if !volumeDirty(path) {
			t.Errorf("marker of %s cleared without a clean unmount", path)
		}
	}
}

func TestReleaseGivesASlowFlushItsOwnMutationBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, base, sb, _ := claimTwoWritableVolumes(t)
		stall := volumeMutationTimeout * 2 / 3
		eng := &stallingUnmountEngine{fakeEngine: base, firstStall: stall}
		m.eng = eng
		start := time.Now()

		if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Fatalf("Release: %v", err)
		}

		want := []time.Time{start.Add(volumeMutationTimeout), start.Add(stall + volumeMutationTimeout)}
		if !slices.EqualFunc(eng.deadlines, want, time.Time.Equal) {
			t.Errorf("unmount deadlines %v, want %v: each volume gets its own budget", eng.deadlines, want)
		}
	})
}

func TestPendingRemovalHoldsVolumesUntilDrained(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	eng := newFakeEngine()
	m := newVolumeManager(t, eng, []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}})
	writable := []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: writable})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}
	eng.removeErrFor = sb.VMName

	if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
		t.Fatal("Release reported success for a VM that survived removal")
	}
	if !volumeDirty(path) {
		t.Error("marker cleared while the VM still holds the image")
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: writable}); !errors.Is(err, ErrVolumeBusy) {
		t.Errorf("claim against a surviving VM: %v, want ErrVolumeBusy", err)
	}

	eng.removeErrFor = ""
	m.retryRemovals(t.Context()).Wait()

	if volumeDirty(path) {
		t.Error("drained removal left the image dirty")
	}
	if holders := volumeHoldersOf(m, "scratch"); holders != (volumeHolders{}) {
		t.Errorf("registry after the drain=%+v, want empty", holders)
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: writable}); err != nil {
		t.Errorf("claim after the drain: %v", err)
	}
}

func TestRestartHoldsVolumesOfAStaleVMUntilItIsRemoved(t *testing.T) {
	for _, tt := range []struct {
		name    string
		claimed types.Volume
		held    volumeHolders
	}{
		{name: "writable", claimed: types.Volume{Name: "scratch", Mode: types.VolumeModeRW}, held: volumeHolders{writers: 1}},
		{name: "read-only", claimed: types.Volume{Name: "scratch"}, held: volumeHolders{readers: 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeVolumeImage(t, "scratch.img", "data")
			dataDir := t.TempDir()
			catalog := []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}}
			eng := newFakeEngine()
			m := newVolumeManagerAt(t, eng, dataDir, catalog)
			sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{tt.claimed}})
			if err != nil {
				t.Fatalf("ClaimProvision: %v", err)
			}
			eng.removeErrFor = sb.VMName
			if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
				t.Fatal("Release reported success for a VM that survived removal")
			}
			eng.mu.Lock()
			eng.disks = map[string][]types.VMDisk{sb.VMName: {{Name: "scratch", ReadOnly: !tt.claimed.RW()}}}
			eng.mu.Unlock()

			restarted := newVolumeManagerAt(t, eng, dataDir, catalog)
			if err := restarted.Reconcile(t.Context()); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if holders := volumeHoldersOf(restarted, "scratch"); holders != tt.held {
				t.Fatalf("registry after the restart=%+v, want %+v", holders, tt.held)
			}

			eng.removeErrFor = ""
			restarted.retryRemovals(t.Context()).Wait()
			if holders := volumeHoldersOf(restarted, "scratch"); holders != (volumeHolders{}) {
				t.Fatalf("registry after the stale VM is gone=%+v, want empty", holders)
			}
		})
	}
}

func TestVolumeDirtyFailsClosed(t *testing.T) {
	image := filepath.Join(t.TempDir(), "scratch.img")
	if err := os.WriteFile(image, []byte("data"), 0o600); err != nil {
		t.Fatalf("write image: %v", err)
	}
	if volumeDirty(image) {
		t.Error("image without a marker reads dirty")
	}
	if err := markVolumeDirty(image); err != nil {
		t.Fatalf("mark dirty: %v", err)
	}
	if !volumeDirty(image) {
		t.Error("marked image reads clean")
	}

	if !volumeDirty(filepath.Join(image, "nested.img")) {
		t.Error("unreadable marker reads clean")
	}
}

func TestReconcileRebuildsVolumeAdmission(t *testing.T) {
	path := writeVolumeImage(t, "scratch.img", "data")
	dataDir := t.TempDir()
	catalog := []config.VolumeSpec{{Name: "scratch", Path: path, Writable: true}}
	eng := newFakeEngine()
	m := newVolumeManagerAt(t, eng, dataDir, catalog)
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{TTL: time.Hour, Volumes: []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}

	m2 := newVolumeManagerAt(t, eng, dataDir, catalog)
	if err := m2.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if holders := volumeHoldersOf(m2, "scratch"); holders != (volumeHolders{writers: 1}) {
		t.Errorf("adopted registry=%+v, want one writer", holders)
	}
	writable := []types.Volume{{Name: "scratch", Mode: types.VolumeModeRW}}
	if _, err := m2.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: writable}); !errors.Is(err, ErrVolumeBusy) {
		t.Errorf("claim against an adopted writer: %v, want ErrVolumeBusy", err)
	}
	if err := m2.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("release adopted claim: %v", err)
	}
	if _, err := m2.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{{Name: "scratch"}}}); err != nil {
		t.Errorf("claim after releasing the adopted writer: %v", err)
	}
}

func TestWritableDiscoveryAndUsageEvent(t *testing.T) {
	readOnly := writeVolumeImage(t, "data.img", "data")
	writable := writeVolumeImage(t, "scratch.img", "scratch")
	m := newVolumeManager(t, newFakeEngine(), []config.VolumeSpec{
		{Name: "data", Path: readOnly},
		{Name: "scratch", Path: writable, Writable: true},
	})

	want := []types.VolumeInfo{
		{Name: "data", DefaultMount: "/volumes/data", SizeBytes: int64(len("data")), Available: true, Nodes: 1},
		{Name: "scratch", DefaultMount: "/volumes/scratch", SizeBytes: int64(len("scratch")), Available: true, Nodes: 1, Writable: true},
	}
	if got := m.Volumes("", nil); !slices.Equal(got, want) {
		t.Errorf("catalog=%+v, want %+v", got, want)
	}

	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{
		{Name: "data"},
		{Name: "scratch", Mode: types.VolumeModeRW},
	}})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}
	for _, event := range usageJournal(t, m) {
		if event.Event != "claim" || event.ID != sb.ID {
			continue
		}
		if !slices.Equal(event.Volumes, []string{"data", "scratch"}) || !slices.Equal(event.VolumesRW, []string{"scratch"}) {
			t.Errorf("claim event volumes=%v rw=%v, want [data scratch] and [scratch]", event.Volumes, event.VolumesRW)
		}
		return
	}
	t.Fatal("claim usage event not found")
}

type stallingUnmountEngine struct {
	*fakeEngine
	firstStall time.Duration
	deadlines  []time.Time
}

func (e *stallingUnmountEngine) UnmountVolume(ctx context.Context, sock, mount string) (bool, error) {
	deadline, _ := ctx.Deadline()
	e.deadlines = append(e.deadlines, deadline)
	if len(e.deadlines) == 1 {
		select {
		case <-time.After(e.firstStall):
		case <-ctx.Done():
			return false, errors.New("read silkd frame: use of closed network connection")
		}
	}
	return e.fakeEngine.UnmountVolume(ctx, sock, mount)
}

func claimTwoWritableVolumes(t *testing.T) (*Manager, *fakeEngine, *types.Sandbox, []string) {
	t.Helper()
	paths := []string{writeVolumeImage(t, "first.img", "first"), writeVolumeImage(t, "second.img", "second")}
	base := newFakeEngine()
	m := newVolumeManager(t, base, []config.VolumeSpec{
		{Name: "first", Path: paths[0], Writable: true},
		{Name: "second", Path: paths[1], Writable: true},
	})
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: []types.Volume{
		{Name: "first", Mode: types.VolumeModeRW},
		{Name: "second", Mode: types.VolumeModeRW},
	}})
	if err != nil {
		t.Fatalf("ClaimProvision: %v", err)
	}
	return m, base, sb, paths
}

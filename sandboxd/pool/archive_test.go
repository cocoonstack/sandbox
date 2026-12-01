package pool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/store"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

const (
	testArchiveRelease = "release"
	testArchiveReap    = "reap"
)

func TestArchivePublishWindowPinsCheckpoint(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)
	stall := &stallingStore{Store: m.ckpts, published: make(chan string, 1), release: make(chan struct{})}
	m.ckpts = stall

	archived := make(chan error, 1)
	go func() { archived <- m.archive(t.Context(), sb) }()
	ck := <-stall.published

	if ckpts, err := m.Checkpoints(t.Context(), ""); err != nil || len(ckpts) != 0 {
		t.Errorf("mid-publish checkpoint visible: %v, %v", ckpts, err)
	}
	if err := m.DeleteCheckpoint(t.Context(), ck, "", DeleteFleet); !errors.Is(err, ErrUnknownCheckpoint) {
		t.Errorf("mid-publish delete: %v, want ErrUnknownCheckpoint", err)
	}
	close(stall.release)
	if err := <-archived; err != nil {
		t.Fatalf("archive: %v", err)
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake archived: %v", err)
	}
}

func TestArchivePublishesUnderTheSandboxLineage(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)
	rec := &lineageStore{Store: m.ckpts}
	m.ckpts = rec
	if err := m.archive(t.Context(), sb); err != nil {
		t.Fatalf("archive: %v", err)
	}
	if rec.lineage != sb.ID {
		t.Errorf("archive lineage = %q, want the sandbox id %q", rec.lineage, sb.ID)
	}
}

func TestArchiveWakeRehibernateWindowAborts(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)
	stall := &stallingStore{Store: m.ckpts, published: make(chan string, 1), release: make(chan struct{})}
	m.ckpts = stall

	archived := make(chan error, 1)
	go func() { archived <- m.archive(t.Context(), sb) }()
	ck := <-stall.published

	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake mid-publish: %v", err)
	}
	hibernateClaim(t, m, sb)
	m.mu.Lock()
	newSnap := sb.HibernateSnap
	m.mu.Unlock()
	close(stall.release)
	if err := <-archived; !errors.Is(err, errWokeMeanwhile) {
		t.Fatalf("archive: %v, want errWokeMeanwhile", err)
	}
	m.mu.Lock()
	archiveCk, hibSnap := sb.ArchiveCk, sb.HibernateSnap
	m.mu.Unlock()
	if archiveCk != "" || hibSnap != newSnap {
		t.Errorf("claim mutated: ArchiveCk=%q HibernateSnap=%q, want \"\" %q", archiveCk, hibSnap, newSnap)
	}
	if _, err := m.ckpts.ReadMeta(t.Context(), ck); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("orphan archive ck not reclaimed: %v", err)
	}
	eng.mu.Lock()
	dropped := slices.Contains(eng.snapRemoves, newSnap)
	eng.mu.Unlock()
	if dropped {
		t.Error("abort dropped the newer hibernate snapshot")
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake after aborted archive: %v", err)
	}
}

func TestArchiveNeverCapturesAGuestThatWokeBeforeItsExport(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)
	m.ckpts = &stagingStore{Store: m.ckpts, onStage: func() {
		if _, _, release, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Errorf("wake before the export: %v", err)
		} else {
			release()
		}
	}}
	if err := m.archive(t.Context(), sb); !errors.Is(err, errWokeMeanwhile) {
		t.Fatalf("archive: %v, want errWokeMeanwhile", err)
	}
	eng.mu.Lock()
	saves := eng.snapSavesEntered
	eng.mu.Unlock()
	if saves != 0 {
		t.Errorf("the archive paused the woken guest for %d snapshot saves", saves)
	}
}

func TestArchiveCkHiddenAcrossNodes(t *testing.T) {
	shared := t.TempDir()
	mkMgr := func() *Manager {
		cfg := &config.Config{
			DataDir: t.TempDir(), CheckpointDir: shared,
			Pools: []config.PoolSpec{archivePool(keepAnHour)},
		}
		return mustManager(t, cfg, newFakeEngine())
	}
	mA, mB := mkMgr(), mkMgr()
	sb := mustClaim(t, mA, testKey)
	mustArchive(t, mA, sb)
	ck := sb.ArchiveCk

	if ckpts, err := mB.Checkpoints(t.Context(), ""); err != nil || len(ckpts) != 0 {
		t.Errorf("peer lists the archive wake image: %v, %v", ckpts, err)
	}
	if err := mB.DeleteCheckpoint(t.Context(), ck, "", DeleteFleet); !errors.Is(err, ErrUnknownCheckpoint) {
		t.Errorf("peer delete: %v, want ErrUnknownCheckpoint", err)
	}
	editView(mB, func(v *configView) { v.ckptTTL = time.Nanosecond })
	mB.sweepExpiredCheckpoints(t.Context())
	if !ckExists(t, mA, ck) {
		t.Fatal("peer TTL sweep deleted the archive wake image")
	}
	if _, _, _, err := mA.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("owner wake after peer sweep: %v", err)
	}
}

func TestReconcileReclaimsOrphanArchiveCk(t *testing.T) {
	eng := newFakeEngine()
	dataDir := t.TempDir()
	claims := map[string]*types.Sandbox{
		"sb_mine": {ID: "sb_mine", VMName: "sbx-gone-1", Key: testKey, Token: "tok"},
	}
	seedClaims(t, dataDir, claims)
	m := newTestManagerAt(t, eng, dataDir)
	seedArchiveCkBy(t, m, "", "ar_00000000000000aa", "sb_mine")
	seedArchiveCkBy(t, m, "", "ar_00000000000000bb", "sb_elsewhere")

	if err := m.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if ckExists(t, m, "ar_00000000000000aa") {
		t.Error("orphan archive ck of a journaled sandbox not reclaimed")
	}
	if !ckExists(t, m, "ar_00000000000000bb") {
		t.Error("another node's archive ck reclaimed")
	}
}

func TestClaimCheckpointRefusesArchive(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)

	if _, err := m.ClaimCheckpoint(t.Context(), sb.ArchiveCk, ClaimOptions{}); !errors.Is(err, ErrUnknownCheckpoint) {
		t.Errorf("branch from archive ck: %v, want ErrUnknownCheckpoint", err)
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("owner wake: %v", err)
	}
}

func TestArchiveLifecycleRoundTrip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		sb := mustClaim(t, m, testKey)
		id, token, origVM := sb.ID, sb.Token, sb.VMName

		backdate(m, sb, 5*time.Second)
		sweepIdle(t, m)
		if hibernated(m) != 1 {
			t.Fatal("idle claim was not hibernated")
		}

		m.archiveOnce(t.Context())
		waitFor(t, func() bool { return archivedCount(m) == 1 })

		m.mu.Lock()
		ck, vm, snap := sb.ArchiveCk, sb.VMName, sb.HibernateSnap
		m.mu.Unlock()
		if ck == "" || vm != "" || snap != "" {
			t.Fatalf("archived record ck=%q vm=%q snap=%q, want ck set + vm/snap cleared", ck, vm, snap)
		}
		if hibernated(m) != 0 {
			t.Error("archived claim still counted as hibernated")
		}
		if !ckExists(t, m, ck) {
			t.Fatal("archive did not publish the checkpoint")
		}
		waitFor(t, func() bool { return eng.removed(origVM) })

		sock, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token})
		if err != nil {
			t.Fatalf("wake archived: %v", err)
		}
		if sock == "" {
			t.Error("wake returned an empty socket")
		}
		m.mu.Lock()
		wokeCk, wokeVM := sb.ArchiveCk, sb.VMName
		m.mu.Unlock()
		if wokeCk != "" || wokeVM == "" {
			t.Errorf("woke record ck=%q vm=%q, want ck cleared + vm set", wokeCk, wokeVM)
		}
		if archivedCount(m) != 0 {
			t.Error("woke claim still counted as archived")
		}
		if ckExists(t, m, ck) {
			t.Error("wake left the consumed checkpoint in the store (double storage billing)")
		}
	})
}

func TestArchivedClaimRefusesCaptureVerbs(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)
	cred := Cred{Token: sb.Token}

	if _, err := m.Checkpoint(t.Context(), sb.ID, cred, "", ""); !errors.Is(err, ErrArchived) {
		t.Errorf("Checkpoint = %v, want ErrArchived", err)
	}
	if _, _, err := m.Promote(t.Context(), sb.ID, cred, "tpl", ""); !errors.Is(err, ErrArchived) {
		t.Errorf("Promote = %v, want ErrArchived", err)
	}
	if _, err := m.Fork(t.Context(), sb.ID, cred, 1, 0, "", ""); !errors.Is(err, ErrArchived) {
		t.Errorf("Fork = %v, want ErrArchived", err)
	}
	if err := m.Hibernate(t.Context(), sb.ID, cred); err != nil {
		t.Errorf("Hibernate of an archived claim = %v, want the no-op success", err)
	}
	if sb.PendingSnap != "" {
		t.Errorf("Hibernate journaled intent %q onto an archived claim", sb.PendingSnap)
	}
}

func TestSweepExpiredCheckpointsIsANoopWithoutTTL(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	ck, err := m.Checkpoint(t.Context(), sb.ID, Cred{Token: sb.Token}, "", "")
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	editView(m, func(v *configView) { v.ckptTTL = 0 })
	m.sweepExpiredCheckpoints(t.Context())
	if !ckExists(t, m, ck.ID) {
		t.Fatal("a zero TTL sweep deleted a checkpoint")
	}
}

func TestArchiveTTLSweepSparesLiveCheckpoint(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	editView(m, func(v *configView) { v.ckptTTL = time.Nanosecond })
	sb := mustClaim(t, m, testKey)
	id, token := sb.ID, sb.Token
	mustArchive(t, m, sb)
	ck := sb.ArchiveCk

	m.sweepExpiredCheckpoints(t.Context())
	if !ckExists(t, m, ck) {
		t.Fatal("TTL sweep deleted the checkpoint backing a live archived sandbox")
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token}); err != nil {
		t.Fatalf("wake after sweep: %v", err)
	}
}

func TestArchiveKeepsForeverWhenDeleteZero(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(0))
	sb := mustClaim(t, m, testKey)
	id, token := sb.ID, sb.Token
	mustArchive(t, m, sb)
	ck := sb.ArchiveCk

	m.mu.Lock()
	zero := sb.Deadline.IsZero()
	m.mu.Unlock()
	if !zero {
		t.Fatalf("archive with delete=0 set Deadline %v, want zero (keep forever)", sb.Deadline)
	}

	m.reapOnce(t.Context())
	if archivedCount(m) != 1 || !ckExists(t, m, ck) {
		t.Fatal("reap purged a keep-forever archived sandbox")
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token}); err != nil {
		t.Fatalf("wake keep-forever archive: %v", err)
	}
}

func TestArchiveRetentionPurge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		sb := claimTenant(t, m, "acme")
		mustArchive(t, m, sb)
		ck := sb.ArchiveCk

		expire(m, sb)

		m.reapOnce(t.Context())
		waitFor(t, func() bool { return archivedCount(m) == 0 })

		waitFor(t, func() bool { return m.Counters().Reaps > 0 })
		if ckExists(t, m, ck) {
			t.Error("purge did not delete the archived checkpoint")
		}
		if got := usageEventsOf(t, m, sb.ID); !strings.HasSuffix(got, "archive,reap,archive_delete") {
			t.Errorf("events %s, want the purge to end the archived span with its reap", got)
		}

		m.mu.Lock()
		live := m.tenantLive["acme"]
		m.mu.Unlock()
		if live != 0 {
			t.Errorf("tenant acme has %d live after purge, want 0", live)
		}
	})
}

func TestArchiveWakeRegrantsTheClaimsLease(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	setTenantCaps(t, m, map[string]int{"acme": 0})
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{TTL: 2 * time.Hour, Tenant: "acme"})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	mustArchive(t, m, sb)
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake: %v", err)
	}
	lease := time.Until(m.deadlineOf(sb))
	if lease < time.Hour || lease > 2*time.Hour {
		t.Errorf("lease after the wake = %v, want the 2h the claim asked for", lease)
	}
}

func TestAnArchivedWakeWhoseClonesStaySilentColdBootsTheLastClone(t *testing.T) {
	for _, tt := range []struct {
		name       string
		probeFails int
		restarts   int
	}{
		{"second clone answers", 1, 0},
		{"no clone answers", wakeRestoreTries, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := newTestManager(t, eng, archivePool(keepAnHour))
			sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{TTL: time.Hour, Env: types.Env{"A": {Value: "a"}}})
			if err != nil {
				t.Fatalf("claim: %v", err)
			}
			mustArchive(t, m, sb)
			ck, clonesBefore := sb.ArchiveCk, eng.cloneCount()
			eng.probeFails = tt.probeFails
			stoppedFirst := false
			eng.startHook = func() { stoppedFirst = eng.stopped[eng.clones[len(eng.clones)-1]] }

			sock, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token})
			if err != nil || sock == "" {
				t.Fatalf("wake: %q, %v", sock, err)
			}
			clones := eng.clones[clonesBefore:]
			if len(clones) != tt.probeFails+1-tt.restarts || !eng.removed(clones[0]) || clones[len(clones)-1] != lockedVMName(sb) {
				t.Errorf("clones %v (first removed %v), want the woken VM to be the last clone", clones, eng.removed(clones[0]))
			}
			if len(eng.starts) != tt.restarts || tt.restarts > 0 && !stoppedFirst {
				t.Errorf("starts %v, stopped first %v, want %d cold boots of a stopped clone", eng.starts, stoppedFirst, tt.restarts)
			}
			if got, _ := m.Sandbox(sb.ID); got.Restarts != tt.restarts || got.RestartedAt.IsZero() != (tt.restarts == 0) {
				t.Errorf("restarts %d at %v, want %d", got.Restarts, got.RestartedAt, tt.restarts)
			}
			if row := journaled(t, m)[sb.ID]; row == nil || row.ArchiveCk != "" || row.Restarts != tt.restarts {
				t.Errorf("journal %+v, want the wake committed with %d restarts", row, tt.restarts)
			}
			if got := eng.guestEnvs[sock]; tt.restarts > 0 && got != "A=\"a\"\n" {
				t.Errorf("guest env %q, want the claim env written after the cold boot", got)
			}
			if ckExists(t, m, ck) {
				t.Error("the wake left the consumed checkpoint in the store")
			}
		})
	}
}

func TestAnArchivedWakeWhoseCloneCannotBeStoppedKeepsTheArchive(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)
	ck, clonesBefore := sb.ArchiveCk, eng.cloneCount()
	eng.probeFails, eng.stopErr = wakeRestoreTries, errors.New("stop failed")

	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
		t.Fatal("wake succeeded, want the clone that cannot be stopped to fail it")
	}
	if len(eng.starts) != 0 {
		t.Errorf("starts %v, want no cold boot", eng.starts)
	}
	for _, vm := range eng.clones[clonesBefore:] {
		if !eng.removed(vm) {
			t.Errorf("clone %s kept, want every clone of the failed wake removed", vm)
		}
	}
	if got, _ := m.Sandbox(sb.ID); !got.Archived || got.Restarts != 0 || !ckExists(t, m, ck) {
		t.Errorf("summary %+v, want the claim still archived on its checkpoint", got)
	}
	if got := usageEventsOf(t, m, sb.ID); strings.Contains(got, "unarchive") {
		t.Errorf("events %q, want no unarchive from a failed wake", got)
	}
	eng.probeFails, eng.stopErr = 0, nil
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Errorf("wake after the guest recovers: %v", err)
	}
}

func TestAnArchivedWakeWhoseColdBootFailsLeavesTheClaimToLiveness(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)
	ck, clonesBefore := sb.ArchiveCk, eng.cloneCount()
	eng.probeFails = wakeRestoreTries + 1

	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
		t.Fatal("wake succeeded, want the failed cold boot to fail it")
	}
	clones := eng.clones[clonesBefore:]
	last := clones[len(clones)-1]
	if !slices.Equal(eng.starts, []string{last}) || eng.removed(last) || last != lockedVMName(sb) || !eng.stopped[last] {
		t.Errorf("starts %v, want one cold boot of the last clone %s, left stopped as the claim's VM", eng.starts, last)
	}
	if got, _ := m.Sandbox(sb.ID); got.Archived || got.Restarts != 0 || got.Failed != "" || ckExists(t, m, ck) {
		t.Errorf("summary %+v, want the checkpoint consumed and the claim running-shaped with no restart", got)
	}
	if events := usageEventsOf(t, m, sb.ID); !strings.HasSuffix(events, "archive,unarchive,vmm_restart,vmm_exit") {
		t.Errorf("events %s, want the unarchive, then the failed cold boot's restart and exit", events)
	}
	runLiveness(t, m)
	if got, _ := m.Sandbox(sb.ID); got.Restarts != 1 || got.Failed != "" {
		t.Errorf("summary after the liveness pass %+v, want the claim restarted from its disk", got)
	}
	if events := usageEventsOf(t, m, sb.ID); !strings.HasSuffix(events, "unarchive,vmm_restart,vmm_exit,vmm_restart") {
		t.Errorf("events %s, want the liveness pass's restart", events)
	}
}

func TestAnArchivedWakeGivesAClaimWithNoImageTheClonesImage(t *testing.T) {
	eng := newFakeEngine()
	eng.imageIDs = map[string]string{testKey.Template: imageA}
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	m.mu.Lock()
	want := sb.ImageID
	sb.ImageID = ""
	m.mu.Unlock()
	mustArchive(t, m, sb)

	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake: %v", err)
	}
	if got, _ := m.byID(sb.ID); want == "" || got.ImageID != want {
		t.Errorf("image %q, want the clone's %q", got.ImageID, want)
	}
	if row := journaled(t, m)[sb.ID]; row == nil || row.ImageID != want {
		t.Errorf("journal %+v, want image %q", row, want)
	}
}

func TestReleaseArchivedDeletesCheckpoint(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	id, token := sb.ID, sb.Token
	mustArchive(t, m, sb)
	ck := sb.ArchiveCk
	removesBefore := len(eng.removedNames())

	if err := m.Release(t.Context(), id, Cred{Token: token}); err != nil {
		t.Fatalf("release archived: %v", err)
	}
	if ckExists(t, m, ck) {
		t.Error("release orphaned the archive checkpoint in the store")
	}
	if got := len(eng.removedNames()); got != removesBefore {
		t.Errorf("release ran Remove %d extra times on a VM-less archived claim", got-removesBefore)
	}
	if _, ok := m.resolve(id, Cred{Token: token}); ok {
		t.Error("released claim still present")
	}
}

func TestArchiveDeleteRetryAfterRestart(t *testing.T) {
	for _, action := range []string{testArchiveRelease, testArchiveReap} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				eng := newFakeEngine()
				dataDir := t.TempDir()
				m := newTestManagerAt(t, eng, dataDir, archivePool(keepAnHour))
				sb := mustClaim(t, m, testKey)
				id, token := sb.ID, sb.Token
				mustArchive(t, m, sb)
				ck := sb.ArchiveCk
				failed := &failingDeleteStore{Store: m.ckpts, attempts: make(chan string, 1)}
				m.ckpts = failed

				switch action {
				case testArchiveRelease:
					if err := m.Release(t.Context(), id, Cred{Token: token}); err != nil {
						t.Fatalf("release: %v", err)
					}
				case testArchiveReap:
					expire(m, sb)
					m.reapOnce(t.Context())
					select {
					case <-failed.attempts:
					case <-time.After(3 * time.Second):
						t.Fatal("reap did not attempt archive deletion")
					}
					waitFor(t, func() bool {
						m.mu.Lock()
						defer m.mu.Unlock()
						_, pending := m.pendingCks[ck]
						return !pending
					})
				}
				if _, ok := m.resolve(id, Cred{Token: token}); ok {
					t.Fatal("removed archive claim survived")
				}
				if !ckExists(t, m, ck) || !archiveCkMarked(m, ck) {
					t.Fatal("failed deletion did not retain the checkpoint and cleanup marker")
				}

				m2 := newTestManagerAt(t, eng, dataDir, archivePool(keepAnHour))
				if err := m2.Reconcile(t.Context()); err != nil {
					t.Fatalf("Reconcile: %v", err)
				}
				if ckExists(t, m2, ck) || archiveCkMarked(m2, ck) {
					t.Fatal("restart did not finish archive deletion")
				}
				if _, ok := m2.resolve(id, Cred{Token: token}); ok {
					t.Fatal("restart revived the removed claim")
				}
			})
		})
	}
}

func TestArchiveWakeDeleteFailureRetries(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)
	ck := sb.ArchiveCk
	base := m.ckpts
	failed := &failingDeleteStore{Store: base, attempts: make(chan string, 1)}
	m.ckpts = failed

	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake: %v", err)
	}
	select {
	case got := <-failed.attempts:
		if got != ck {
			t.Fatalf("deleted checkpoint %s, want %s", got, ck)
		}
	default:
		t.Fatal("wake did not attempt archive deletion")
	}
	if !ckExists(t, m, ck) || !archiveCkMarked(m, ck) {
		t.Fatal("failed wake deletion did not retain the checkpoint and cleanup marker")
	}

	m.ckpts = base
	m.retryArchiveDeletes(t.Context())
	if ckExists(t, m, ck) || archiveCkMarked(m, ck) {
		t.Fatal("retry did not finish wake archive deletion")
	}
}

func TestArchiveWakeRequiresDeleteMarker(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)
	ck := sb.ArchiveCk
	blocker := filepath.Join(m.dataDir, archiveDeleteDir)
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatalf("block marker dir: %v", err)
	}
	removesBefore := len(eng.removedNames())

	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
		t.Fatal("wake succeeded with an unwritable marker dir")
	}
	m.mu.Lock()
	archived := m.claimed[sb.ID] == sb && sb.ArchiveCk == ck && sb.VMName == ""
	m.mu.Unlock()
	if !archived || !ckExists(t, m, ck) {
		t.Fatal("failed wake did not retain the archived claim and checkpoint")
	}
	claims, err := newClaimStore(m.dataDir, false).load()
	if err != nil || claims[sb.ID] == nil || claims[sb.ID].ArchiveCk != ck {
		t.Fatalf("failed wake changed the durable archive claim: %+v, %v", claims[sb.ID], err)
	}
	if got := len(eng.removedNames()); got != removesBefore+1 {
		t.Errorf("failed wake removed %d VMs, want 1", got-removesBefore)
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatalf("unblock marker dir: %v", err)
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake after heal: %v", err)
	}
	if ckExists(t, m, ck) || archiveCkMarked(m, ck) {
		t.Fatal("healed wake did not delete the checkpoint")
	}
}

func TestArchiveRemovalCommitPinsCheckpoint(t *testing.T) {
	for _, action := range []string{testArchiveRelease, testArchiveReap} {
		t.Run(action, func(t *testing.T) {
			eng := newFakeEngine()
			m := newTestManager(t, eng, archivePool(keepAnHour))
			sb := mustClaim(t, m, testKey)
			mustArchive(t, m, sb)
			id, token, ck := sb.ID, sb.Token, sb.ArchiveCk
			if action == testArchiveReap {
				expire(m, sb)
			}

			m.store.writeMu.Lock()
			unlock := sync.OnceFunc(m.store.writeMu.Unlock)
			t.Cleanup(unlock)
			done := make(chan error, 1)
			go func() {
				if action == testArchiveRelease {
					done <- m.Release(t.Context(), id, Cred{Token: token})
					return
				}
				m.reapOnce(t.Context())
				done <- nil
			}()
			waitFor(t, func() bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				_, claimed := m.claimed[id]
				_, pending := m.pendingCks[ck]
				return !claimed && pending
			})
			m.retryArchiveDeletes(t.Context())
			if !ckExists(t, m, ck) {
				t.Error("retry deleted the checkpoint before the claims commit")
			}
			breakStore(t, m)
			unlock()
			if err := <-done; action == testArchiveRelease && err == nil {
				t.Fatal("release succeeded despite a persist failure")
			}
			waitFor(t, func() bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				_, claimed := m.claimed[id]
				_, pending := m.pendingCks[ck]
				return claimed && !pending
			})
			m.retryArchiveDeletes(t.Context())
			if !ckExists(t, m, ck) {
				t.Error("retry deleted the checkpoint restored by rollback")
			}
			healStore(t, m)
			if _, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token}); err != nil {
				t.Fatalf("wake after rollback: %v", err)
			}
		})
	}
}

func TestArchiveRemovalRequiresDeleteMarker(t *testing.T) {
	for _, action := range []string{testArchiveRelease, testArchiveReap} {
		t.Run(action, func(t *testing.T) {
			eng := newFakeEngine()
			m := newTestManager(t, eng, archivePool(keepAnHour))
			sb := mustClaim(t, m, testKey)
			id, token := sb.ID, sb.Token
			mustArchive(t, m, sb)
			ck := sb.ArchiveCk
			blocker := filepath.Join(m.dataDir, archiveDeleteDir)
			if err := os.WriteFile(blocker, nil, 0o600); err != nil {
				t.Fatalf("block marker dir: %v", err)
			}

			switch action {
			case testArchiveRelease:
				if err := m.Release(t.Context(), id, Cred{Token: token}); err == nil {
					t.Fatal("release succeeded with an unwritable marker dir")
				}
			case testArchiveReap:
				expire(m, sb)
				m.reapOnce(t.Context())
			}
			if _, ok := m.resolve(id, Cred{Token: token}); !ok {
				t.Fatal("claim dropped despite an unmarkable delete intent")
			}
			if !pinnedHidden(t, m, ck) {
				t.Error("kept ck is not pinned after an aborted removal")
			}

			if err := os.Remove(blocker); err != nil {
				t.Fatalf("unblock marker dir: %v", err)
			}
			if err := m.Release(t.Context(), id, Cred{Token: token}); err != nil {
				t.Fatalf("release after heal: %v", err)
			}
			if ckExists(t, m, ck) || archiveCkMarked(m, ck) {
				t.Fatal("healed release did not delete the checkpoint")
			}
		})
	}
}

func TestArchiveDeleteRetryRechecksWakeRollback(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	mustArchive(t, m, sb)
	id, token, ck := sb.ID, sb.Token, sb.ArchiveCk

	m.store.writeMu.Lock()
	unlock := sync.OnceFunc(m.store.writeMu.Unlock)
	t.Cleanup(unlock)
	woke := make(chan error, 1)
	go func() {
		_, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token})
		woke <- err
	}()
	waitFor(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return sb.ArchiveCk == ""
	})
	if !archiveCkMarked(m, ck) {
		t.Fatal("wake dropped the journal reference before marking the checkpoint")
	}
	retried := make(chan struct{})
	go func() {
		m.retryArchiveDeletes(t.Context())
		close(retried)
	}()
	select {
	case <-retried:
	case <-time.After(3 * time.Second):
		t.Fatal("retry did not defer the checkpoint still referenced by the journal")
	}
	if !ckExists(t, m, ck) {
		t.Fatal("retry deleted the checkpoint before wake persistence completed")
	}
	breakStore(t, m)
	unlock()
	if err := <-woke; err == nil {
		t.Fatal("wake succeeded despite a persist failure")
	}
	m.mu.Lock()
	archived := sb.ArchiveCk == ck && sb.VMName == ""
	m.mu.Unlock()
	if !archived || !ckExists(t, m, ck) {
		t.Fatal("retry deleted the archive restored by wake rollback")
	}
	healStore(t, m)
	if _, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token}); err != nil {
		t.Fatalf("wake after rollback: %v", err)
	}
	if ckExists(t, m, ck) || archiveCkMarked(m, ck) {
		t.Fatal("wake after rollback did not delete the checkpoint")
	}
}

func TestIdleOnceSkipsArchived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		sb := mustClaim(t, m, testKey)
		mustArchive(t, m, sb)
		hibBefore := eng.hibernateCount()
		backdate(m, sb, time.Hour)

		sb.Transition.Lock()
		m.idleOnce(t.Context())
		picked := m.sweeps.idle.Load()
		sb.Transition.Unlock()
		waitFor(t, func() bool { return !m.sweeps.idle.Load() })
		if picked {
			t.Error("idle sweep picked an archived claim")
		}
		if got := eng.hibernateCount(); got != hibBefore {
			t.Errorf("idle sweep hibernated an archived claim: %d->%d", hibBefore, got)
		}
		if archivedCount(m) != 1 {
			t.Error("idle sweep disturbed the archived claim")
		}
	})
}

func TestDeleteCheckpointCannotBrickArchive(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	id, token := sb.ID, sb.Token
	mustArchive(t, m, sb)
	ck := sb.ArchiveCk

	if ckpts, err := m.Checkpoints(t.Context(), ""); err != nil || len(ckpts) != 0 {
		t.Fatalf("Checkpoints listed %d records, want the archive image hidden (%v)", len(ckpts), err)
	}
	if err := m.DeleteCheckpoint(t.Context(), ck, "", DeleteFleet); !errors.Is(err, ErrUnknownCheckpoint) {
		t.Fatalf("DeleteCheckpoint(archive ck) = %v, want ErrUnknownCheckpoint", err)
	}
	if !ckExists(t, m, ck) {
		t.Fatal("DeleteCheckpoint removed the archive image backing a live sandbox")
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), id, Cred{Token: token}); err != nil {
		t.Fatalf("wake after delete attempt: %v", err)
	}
}

func TestArchivePersistFailureRollsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		sb := mustClaim(t, m, testKey)
		hibernateClaim(t, m, sb)
		snap, vm := sb.HibernateSnap, sb.VMName
		breakStore(t, m)

		if err := m.archive(t.Context(), sb); err == nil {
			t.Fatal("archive succeeded despite a persist failure")
		}
		m.mu.Lock()
		ck, gotSnap, gotVM := sb.ArchiveCk, sb.HibernateSnap, sb.VMName
		m.mu.Unlock()
		if ck != "" || gotSnap != snap || gotVM != vm {
			t.Errorf("not rolled back: ArchiveCk=%q snap=%q vm=%q, want hibernated %q/%q", ck, gotSnap, gotVM, snap, vm)
		}
		if eng.removed(vm) {
			t.Error("archive destroyed the VM after a failed persist")
		}
		if ckpts, err := m.Checkpoints(t.Context(), ""); err != nil || len(ckpts) != 0 {
			t.Errorf("orphaned archive ck not cleaned up: %d records (%v)", len(ckpts), err)
		}
		healStore(t, m)
	})
}

func TestArchivedClaimRollsBackOnPersistFailure(t *testing.T) {
	tests := []struct {
		name  string
		setup func(m *Manager, sb *types.Sandbox)
		act   func(t *testing.T, m *Manager, sb *types.Sandbox, ck string)
	}{
		{
			name: "release",
			act: func(t *testing.T, m *Manager, sb *types.Sandbox, _ string) {
				if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
					t.Fatal("release succeeded despite a persist failure")
				}
				if _, ok := m.resolve(sb.ID, Cred{Token: sb.Token}); !ok {
					t.Error("release dropped the claim despite a failed persist")
				}
			},
		},
		{
			name: "wake",
			act: func(t *testing.T, m *Manager, sb *types.Sandbox, ck string) {
				if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err == nil {
					t.Fatal("wake succeeded despite a persist failure")
				}
				m.mu.Lock()
				archived := sb.ArchiveCk == ck && sb.VMName == ""
				m.mu.Unlock()
				if !archived {
					t.Error("wake did not roll the record back to archived on a failed persist")
				}
			},
		},
		{
			name:  "reap purge",
			setup: expire,
			act: func(t *testing.T, m *Manager, sb *types.Sandbox, _ string) {
				m.reapOnce(t.Context())
				m.mu.Lock()
				_, present := m.claimed[sb.ID]
				m.mu.Unlock()
				if !present {
					t.Error("reap dropped the archived claim despite a failed persist")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newTestManager(t, newFakeEngine(), archivePool(keepAnHour))
				sb := mustClaim(t, m, testKey)
				mustArchive(t, m, sb)
				ck := sb.ArchiveCk
				if tt.setup != nil {
					tt.setup(m, sb)
				}
				breakStore(t, m)

				tt.act(t, m, sb, ck)
				if !pinnedHidden(t, m, ck) {
					t.Errorf("kept ck is not pinned after a failed %s", tt.name)
				}
				healStore(t, m)
			})
		})
	}
}

func TestArchiveOnceSkipsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		sb := mustClaim(t, m, testKey)
		hibernateClaim(t, m, sb)
		backdate(m, sb, time.Hour)

		m.mu.Lock()
		m.archiving[sb.ID] = struct{}{}
		m.mu.Unlock()
		exportsBefore := eng.exportCount()

		m.archiveOnce(t.Context())
		waitFor(t, func() bool { return !m.sweeps.archive.Load() })
		if got := eng.exportCount(); got != exportsBefore {
			t.Errorf("archiveOnce double-exported an in-flight sandbox: %d->%d", exportsBefore, got)
		}
		if archivedCount(m) != 0 {
			t.Error("archiveOnce archived a sandbox already being archived elsewhere")
		}
	})
}

func TestAClaimWokenWhileItWaitsForItsArchiveRenews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		m.maintSem = make(chan struct{}, 1)
		first, second := mustClaim(t, m, testKey), mustClaim(t, m, testKey)
		for _, sb := range []*types.Sandbox{first, second} {
			hibernateClaim(t, m, sb)
			backdate(m, sb, time.Hour)
		}
		stall := &stallingStore{Store: m.ckpts, published: make(chan string, 1), release: make(chan struct{})}
		m.ckpts = stall

		m.archiveOnce(t.Context())
		<-stall.published
		eng.mu.Lock()
		exported := eng.exports[len(eng.exports)-1]
		eng.mu.Unlock()
		m.mu.Lock()
		if exported != first.HibernateSnap {
			first, second = second, first
		}
		_, marked := m.archiving[second.ID]
		m.mu.Unlock()
		if marked {
			t.Errorf("%s carries the archive mark while it waits for its archive", second.ID)
		}

		_, _, release, err := m.WakeAgentSocket(t.Context(), second.ID, Cred{Token: second.Token})
		if err != nil {
			t.Fatalf("wake the waiting claim: %v", err)
		}
		release()
		if _, err := m.Renew(t.Context(), second.ID, Cred{Token: second.Token}, time.Hour, ""); err != nil {
			t.Errorf("renew the woken claim: %v, want nil", err)
		}

		close(stall.release)
		waitFor(t, func() bool { return !m.sweeps.archive.Load() })
		m.mu.Lock()
		firstCk, secondCk, secondSnap, secondVM := first.ArchiveCk, second.ArchiveCk, second.HibernateSnap, second.VMName
		m.mu.Unlock()
		if firstCk == "" {
			t.Error("the held archive did not finish")
		}
		if secondCk != "" || secondSnap != "" || secondVM == "" {
			t.Errorf("woken claim ck=%q snap=%q vm=%q, want it running and not archived", secondCk, secondSnap, secondVM)
		}
	})
}

func TestArchiveWakeEvictsRecLock(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)
	base := lockCount(m)
	if err := m.archive(t.Context(), sb); err != nil {
		t.Fatalf("archive: %v", err)
	}
	if _, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake archived: %v", err)
	}
	if got := lockCount(m); got != base {
		t.Errorf("recLocks grew %d->%d over an archive+wake cycle, want no growth", base, got)
	}
}

func TestMarkArchiveCksKeepsOnlyTheIDsItCouldNotMark(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	good := []string{"ck_00000000000000a1", "ck_00000000000000a2"}
	failed := m.ckMarks.markAll([]string{good[0], "not-a-ck", good[1]})
	if len(failed) != 1 || failed["not-a-ck"] == nil {
		t.Fatalf("failed %v, want only the invalid id", failed)
	}
	for _, ck := range good {
		if !archiveCkMarked(m, ck) {
			t.Errorf("%s not marked: an invalid id beside it blocked the batch", ck)
		}
	}
	if failed := m.ckMarks.markAll(nil); failed != nil {
		t.Errorf("an empty batch reported %v", failed)
	}
}

func BenchmarkReapPurgesArchivedClaims(b *testing.B) {
	m := newTestManager(b, newFakeEngine())
	b.ReportAllocs()
	var purged uint64
	for b.Loop() {
		b.StopTimer()
		for m.counters.reaps.Load() < purged {
			runtime.Gosched()
		}
		purged += 500
		past := time.Now().Add(-time.Minute)
		m.mu.Lock()
		for i := range 500 {
			sb := &types.Sandbox{ID: fmt.Sprintf("sb_p%05d", i), Key: testKey, Deadline: past, ArchiveCk: fmt.Sprintf("ck_%016x", i), OnExpire: types.ExpireArchive}
			m.addClaimLocked(sb)
		}
		m.mu.Unlock()
		b.StartTimer()
		m.reapOnce(b.Context())
	}
	for m.counters.reaps.Load() < purged {
		runtime.Gosched()
	}
}

type stagingStore struct {
	store.Store
	onStage func()
}

func (s *stagingStore) Stage(id string) (string, error) {
	s.onStage()
	return s.Store.Stage(id)
}

type stallingStore struct {
	store.Store
	published chan string
	release   chan struct{}
}

func (s *stallingStore) Publish(ctx context.Context, staging, id, lineage string) error {
	if err := s.Store.Publish(ctx, staging, id, lineage); err != nil {
		return err
	}
	s.published <- id
	<-s.release
	return nil
}

type lineageStore struct {
	store.Store
	lineage string
}

func (s *lineageStore) Publish(ctx context.Context, staging, id, lineage string) error {
	s.lineage = lineage
	return s.Store.Publish(ctx, staging, id, lineage)
}

type failingDeleteStore struct {
	store.Store
	attempts chan string
}

func (s *failingDeleteStore) Delete(_ context.Context, id string) error {
	select {
	case s.attempts <- id:
	default:
	}
	return errors.New("delete failed")
}

func archivedCount(m *Manager) int {
	_, g := m.Info()
	return g.Archived
}

func archiveCkMarked(m *Manager, ck string) bool {
	_, err := os.Stat(filepath.Join(m.dataDir, archiveDeleteDir, ck))
	return err == nil
}

func pinnedHidden(t *testing.T, m *Manager, ck string) bool {
	t.Helper()
	ckpts, err := m.Checkpoints(t.Context(), "")
	return err == nil && len(ckpts) == 0 && ckExists(t, m, ck)
}

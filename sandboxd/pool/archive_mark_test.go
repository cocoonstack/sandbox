package pool

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/store"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

const archivedOrArchiving = "it is archived or archiving"

func TestAClaimTakenFromARunningArchiveExportIsNotArchiving(t *testing.T) {
	tests := []struct {
		name string
		take func(t *testing.T, m *Manager, eng *fakeEngine, sb *types.Sandbox) *types.Sandbox
	}{
		{"wake", func(t *testing.T, m *Manager, _ *fakeEngine, sb *types.Sandbox) *types.Sandbox {
			if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
				t.Fatalf("wake: %v", err)
			}
			return sb
		}},
		{"cold boot wake", func(t *testing.T, m *Manager, eng *fakeEngine, sb *types.Sandbox) *types.Sandbox {
			eng.mu.Lock()
			eng.probeFails = wakeRestoreTries
			eng.mu.Unlock()
			if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
				t.Fatalf("wake: %v", err)
			}
			if got, _ := m.Sandbox(sb.ID); got.Restarts != 1 {
				t.Fatalf("restarts %d, want the wake to cold-boot the disk", got.Restarts)
			}
			return sb
		}},
		{"resize", func(t *testing.T, m *Manager, _ *fakeEngine, sb *types.Sandbox) *types.Sandbox {
			if err := m.Resize(t.Context(), sb.ID, types.SizeXLarge); err != nil {
				t.Fatalf("resize: %v", err)
			}
			next, ok := m.byID(sb.ID)
			if !ok || next == sb || next.Key != xlargeKey {
				t.Fatalf("record after resize %+v, want a new xlarge record", next)
			}
			return next
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				eng := newFakeEngine()
				m, sb, stall, ck := holdArchiveExport(t, eng)

				cur := tt.take(t, m, eng, sb)
				if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); err != nil {
					t.Errorf("renew of the taken claim: %v, want nil", err)
				}
				m.mu.Lock()
				settled, blocker := m.vmSettledLocked(cur), m.moveBlocker(cur)
				m.mu.Unlock()
				if !settled || blocker == archivedOrArchiving {
					t.Errorf("taken claim settled=%t move blocker %q, want settled and not archiving", settled, blocker)
				}

				hibernateClaim(t, m, cur)
				backdate(m, cur, time.Hour)
				m.mu.Lock()
				due := m.archiveDueLocked(cur, time.Now())
				_, marked := m.archiving[sb.ID]
				m.mu.Unlock()
				if due || !marked {
					t.Errorf("second archive due=%t mark=%t while the first export runs, want not due and marked", due, marked)
				}

				close(stall.release)
				waitFor(t, func() bool { return !m.sweeps.archive.Load() })
				m.mu.Lock()
				_, marked = m.archiving[sb.ID]
				archived := cur.ArchiveCk
				m.mu.Unlock()
				if marked || archived != "" {
					t.Errorf("after the export mark=%t ck=%q, want no mark and no archive", marked, archived)
				}
				if _, err := m.ckpts.ReadMeta(t.Context(), ck); !errors.Is(err, store.ErrNotFound) {
					t.Errorf("the export's ck: %v, want it reclaimed as woken meanwhile", err)
				}

				if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
					t.Fatalf("wake with no export running: %v", err)
				}
				m.mu.Lock()
				_, marked = m.archiving[sb.ID]
				m.mu.Unlock()
				if marked {
					t.Error("a wake with no export running left an archive mark")
				}
			})
		})
	}
}

func TestAClaimNobodyTakesFromARunningArchiveExportStaysArchiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, sb, stall, _ := holdArchiveExport(t, newFakeEngine())

		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); !errors.Is(err, ErrArchived) {
			t.Errorf("renew mid-export: %v, want ErrArchived", err)
		}
		m.mu.Lock()
		blocker := m.moveBlocker(sb)
		m.mu.Unlock()
		if blocker != archivedOrArchiving {
			t.Errorf("move blocker %q, want %q", blocker, archivedOrArchiving)
		}

		close(stall.release)
		waitFor(t, func() bool { return !m.sweeps.archive.Load() })
		m.mu.Lock()
		archived := sb.ArchiveCk
		m.mu.Unlock()
		if archived == "" {
			t.Error("the held export did not archive the claim")
		}
	})
}

func TestAWakeOfAClaimWhoseArchiveJobIsTearingDownIsNotArchiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m, sb := newArchiveDueClaim(t, eng)
		stall := make(chan struct{})
		eng.mu.Lock()
		eng.removeStall = stall
		eng.mu.Unlock()
		m.archiveOnce(t.Context())
		synctest.Wait()
		eng.mu.Lock()
		eng.removeStall = nil
		eng.mu.Unlock()
		m.mu.Lock()
		archived := sb.ArchiveCk
		m.mu.Unlock()
		if archived == "" {
			t.Fatal("the archive did not commit before its teardown")
		}

		if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Fatalf("wake the archived claim: %v", err)
		}
		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); err != nil {
			t.Errorf("renew of the woken claim: %v, want nil", err)
		}
		m.mu.Lock()
		settled, blocker := m.vmSettledLocked(sb), m.moveBlocker(sb)
		_, marked := m.archiving[sb.ID]
		m.mu.Unlock()
		if !settled || blocker == archivedOrArchiving || !marked {
			t.Errorf("woken claim settled=%t move blocker %q mark=%t, want settled, not archiving, and the job still marked", settled, blocker, marked)
		}

		close(stall)
		waitFor(t, func() bool { return !m.sweeps.archive.Load() })
		m.mu.Lock()
		_, marked = m.archiving[sb.ID]
		archived = sb.ArchiveCk
		m.mu.Unlock()
		if marked || archived != "" {
			t.Errorf("after the teardown mark=%t ck=%q, want no mark and the claim running", marked, archived)
		}
	})
}

func TestAReapPauseLeavesAClaimAWakeTookSinceItWasMarked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m, sb := newExpiredArchiveClaim(t, eng)
		markArchiving(m, sb)
		hibernateClaim(t, m, sb)
		lease := wakeLapsedClaim(t, m, sb)
		hibernates, exports := len(eng.hibernates), eng.exportCount()

		if err := m.pauseArchive(t.Context(), sb); !errors.Is(err, errWokeMeanwhile) {
			t.Errorf("pause archive: %v, want errWokeMeanwhile", err)
		}
		m.mu.Lock()
		_, marked := m.archiving[sb.ID]
		running, deadline := runningShaped(sb), sb.Deadline
		m.mu.Unlock()
		if len(eng.hibernates) != hibernates || eng.exportCount() != exports {
			t.Errorf("hibernates %d exports %d, want %d and %d: the job must leave the claim", len(eng.hibernates), eng.exportCount(), hibernates, exports)
		}
		if marked || !running || !deadline.Equal(lease) {
			t.Errorf("after the job mark=%t running=%t deadline %v, want no mark and the claim running with the wake's lease %v", marked, running, deadline, lease)
		}

		granted, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 24*time.Hour, "")
		if err != nil {
			t.Fatalf("renew after the job: %v", err)
		}
		m.mu.Lock()
		deadline = sb.Deadline
		m.mu.Unlock()
		if !deadline.Equal(granted) {
			t.Errorf("deadline %v, want the granted %v", deadline, granted)
		}
	})
}

func TestAnArchiveLeavesAClaimAWakeTookSinceItWasMarked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m, sb := newExpiredArchiveClaim(t, eng)
		hibernateClaim(t, m, sb)
		markArchiving(m, sb)
		lease := wakeLapsedClaim(t, m, sb)
		hibernateClaim(t, m, sb)
		m.mu.Lock()
		snap := sb.HibernateSnap
		m.mu.Unlock()
		exports := eng.exportCount()
		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); !errors.Is(err, ErrArchived) {
			t.Errorf("renew of the hibernated claim before the job: %v, want ErrArchived", err)
		}

		if err := m.archive(t.Context(), sb); !errors.Is(err, errWokeMeanwhile) {
			t.Errorf("archive: %v, want errWokeMeanwhile", err)
		}
		m.mu.Lock()
		_, marked := m.archiving[sb.ID]
		archived, kept, deadline := sb.ArchiveCk, sb.HibernateSnap, sb.Deadline
		m.mu.Unlock()
		if marked || archived != "" || kept != snap || eng.exportCount() != exports {
			t.Errorf("after the job mark=%t ck=%q snap=%q exports %d, want no mark, not archived, snap %q, %d exports", marked, archived, kept, eng.exportCount(), snap, exports)
		}
		if !deadline.Equal(lease) {
			t.Errorf("deadline %v, want the wake's lease %v, not the retention deadline", deadline, lease)
		}
	})
}

func TestAReapPauseOfAClaimUnderEvacuationArchivesItThoughAWakeTookIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, sb := newExpiredArchiveClaim(t, newFakeEngine())
		markArchiving(m, sb)
		hibernateClaim(t, m, sb)
		wakeLapsedClaim(t, m, sb)
		m.mu.Lock()
		m.evac = &evacuation{pending: map[string]*types.Sandbox{sb.ID: sb}, stop: func() {}}
		m.mu.Unlock()

		if err := m.pauseArchive(t.Context(), sb); err != nil {
			t.Fatalf("pause archive: %v", err)
		}
		m.mu.Lock()
		archived := sb.ArchiveCk
		m.mu.Unlock()
		if archived == "" {
			t.Error("the evacuation's pause did not archive the claim")
		}
	})
}

func TestAnExpiredRowJobLeavesAClaimAWakeTookSinceItWasMarked(t *testing.T) {
	c := newReplicaCluster(t)
	a := c.node(t, "a", t.TempDir(), keepAnHour)
	sb := mustClaim(t, a, testKey)
	replicateNow(t, a, sb)
	replica := a.replicaOf(sb)
	hibernateClaim(t, a, sb)
	mustSetPools(t, a, []config.PoolSpec{{PoolKey: testKey, Warm: 1}})
	expire(a, sb)
	a.mu.Lock()
	drops := a.expiryDropsRow(sb)
	a.mu.Unlock()
	if !drops {
		t.Fatal("the expired hibernated claim does not take the replica arm of the reap")
	}
	markArchiving(a, sb)
	if err := a.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake: %v", err)
	}
	granted, err := a.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, "")
	if err != nil {
		t.Fatalf("renew of the woken claim: %v", err)
	}

	a.unrowExpired(t.Context(), sb)

	rec, ok, err := c.reg.Get(t.Context(), sb.ID)
	if err != nil || !ok || rec.Consumed || rec.Checkpoint != replica {
		t.Errorf("row %+v present %v err %v, want the replica's row %s unconsumed", rec, ok, err, replica)
	}
	if a.replicaOf(sb) != replica || !ckExists(t, a, replica) {
		t.Errorf("replica %q ck kept %v, want %s kept", a.replicaOf(sb), ckExists(t, a, replica), replica)
	}
	a.mu.Lock()
	_, marked := a.archiving[sb.ID]
	running, deadline := runningShaped(sb), sb.Deadline
	a.mu.Unlock()
	if marked || !running || !deadline.Equal(granted) {
		t.Errorf("after the job mark=%t running=%t deadline %v, want no mark and the claim running with the renewed lease %v", marked, running, deadline, granted)
	}
}

func TestAResizeUndoneDuringAnArchiveExportStaysArchiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, sb, stall, _ := holdArchiveExport(t, newFakeEngine())
		breakStore(t, m)

		if err := m.Resize(t.Context(), sb.ID, types.SizeXLarge); err == nil {
			t.Fatal("resize reported success although the journal write failed")
		}
		healStore(t, m)
		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); !errors.Is(err, ErrArchived) {
			t.Errorf("renew after the undone resize: %v, want ErrArchived", err)
		}
		m.mu.Lock()
		blocker := m.moveBlocker(sb)
		m.mu.Unlock()
		if blocker != archivedOrArchiving {
			t.Errorf("move blocker %q, want %q", blocker, archivedOrArchiving)
		}

		close(stall.release)
		waitFor(t, func() bool { return !m.sweeps.archive.Load() })
		m.mu.Lock()
		archived := sb.ArchiveCk
		m.mu.Unlock()
		if archived == "" {
			t.Error("the held export did not archive the claim the undone resize left hibernated")
		}
	})
}

func holdArchiveExport(t *testing.T, eng *fakeEngine) (*Manager, *types.Sandbox, *stallingStore, string) {
	t.Helper()
	m, sb := newArchiveDueClaim(t, eng)
	stall := &stallingStore{Store: m.ckpts, published: make(chan string, 1), release: make(chan struct{})}
	m.ckpts = stall
	m.archiveOnce(t.Context())
	return m, sb, stall, <-stall.published
}

func newArchiveDueClaim(t *testing.T, eng *fakeEngine) (*Manager, *types.Sandbox) {
	t.Helper()
	xlarge := archivePool(keepAnHour)
	xlarge.PoolKey, xlarge.Storage = xlargeKey, "40G"
	m := newTestManager(t, eng, archivePool(keepAnHour), xlarge)
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)
	backdate(m, sb, time.Hour)
	return m, sb
}

func newExpiredArchiveClaim(t *testing.T, eng *fakeEngine) (*Manager, *types.Sandbox) {
	t.Helper()
	m := newTestManager(t, eng, archivePool(keepAnHour))
	sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{TTL: 2 * time.Hour, OnExpire: types.ExpireArchive})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	expire(m, sb)
	return m, sb
}

func markArchiving(m *Manager, sb *types.Sandbox) {
	m.mu.Lock()
	m.archiving[sb.ID] = false
	m.mu.Unlock()
}

func wakeLapsedClaim(t *testing.T, m *Manager, sb *types.Sandbox) time.Time {
	t.Helper()
	if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake: %v", err)
	}
	m.mu.Lock()
	lease := sb.Deadline
	m.mu.Unlock()
	if !lease.After(time.Now()) {
		t.Fatalf("lease %v after the wake, want the lapsed lease renewed", lease)
	}
	return lease
}

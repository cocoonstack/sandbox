package pool

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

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

func TestAReapPauseOfAClaimAWakeTookStaysArchiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, archivePool(keepAnHour))
		sb, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{TTL: time.Hour, OnExpire: types.ExpireArchive})
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		m.mu.Lock()
		m.archiving[sb.ID] = false
		m.mu.Unlock()
		hibernateClaim(t, m, sb)
		if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Fatalf("wake: %v", err)
		}
		paused := make(chan struct{})
		eng.mu.Lock()
		eng.hibernateStall = paused
		eng.mu.Unlock()
		stall := &stallingStore{Store: m.ckpts, published: make(chan string, 1), release: make(chan struct{})}
		m.ckpts = stall
		done := make(chan error, 1)
		go func() { done <- m.pauseArchive(t.Context(), sb) }()
		synctest.Wait()
		m.mu.Lock()
		pending := sb.PendingSnap
		m.mu.Unlock()
		if pending == "" {
			t.Fatal("the pause is not held after its hibernate intent")
		}
		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 24*time.Hour, ""); !errors.Is(err, ErrArchived) {
			t.Errorf("renew mid-hibernate: %v, want ErrArchived", err)
		}

		close(paused)
		<-stall.published
		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 24*time.Hour, ""); !errors.Is(err, ErrArchived) {
			t.Errorf("renew mid-export: %v, want ErrArchived", err)
		}

		close(stall.release)
		if err := <-done; err != nil {
			t.Fatalf("pause archive: %v", err)
		}
		m.mu.Lock()
		archived, deadline := sb.ArchiveCk, sb.Deadline
		m.mu.Unlock()
		if retention := time.Now().Add(keepAnHour * time.Second); archived == "" || !deadline.Equal(retention) {
			t.Errorf("after the export ck=%q deadline %v, want archived with the retention deadline %v", archived, deadline, retention)
		}
	})
}

func TestAnArchiveOfAClaimAWakeTookAndHibernatedAgainStaysArchiving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newTestManager(t, newFakeEngine(), archivePool(keepAnHour))
		sb := mustClaim(t, m, testKey)
		hibernateClaim(t, m, sb)
		m.mu.Lock()
		m.archiving[sb.ID] = false
		m.mu.Unlock()
		if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Fatalf("wake: %v", err)
		}
		hibernateClaim(t, m, sb)
		stall := &stallingStore{Store: m.ckpts, published: make(chan string, 1), release: make(chan struct{})}
		m.ckpts = stall
		done := make(chan error, 1)
		go func() { done <- m.archive(t.Context(), sb) }()
		<-stall.published

		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); !errors.Is(err, ErrArchived) {
			t.Errorf("renew mid-export: %v, want ErrArchived", err)
		}

		close(stall.release)
		if err := <-done; err != nil {
			t.Fatalf("archive: %v", err)
		}
		m.mu.Lock()
		archived := sb.ArchiveCk
		m.mu.Unlock()
		if archived == "" {
			t.Error("the held export did not archive the claim")
		}
	})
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

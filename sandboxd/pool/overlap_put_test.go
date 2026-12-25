package pool

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestAFailedPUTKeepsAnIdenticalConcurrentPUT(t *testing.T) {
	t.Run("cpu weight", func(t *testing.T) {
		m := newTestManager(t, newFakeEngine())
		sb := mustClaim(t, m, testKey)
		overlapPUTs(t, m, func() error { return m.SetCPUWeight(t.Context(), sb.ID, heavy) })
		runLiveness(t, m)
		assertWeight(t, m, sb, heavy)
	})
	t.Run("egress limit", func(t *testing.T) {
		m := newTestManager(t, newFakeEngine())
		sb := mustClaim(t, m, testKey)
		overlapPUTs(t, m, func() error { return m.SetEgressLimit(t.Context(), sb.ID, capped) })
		if got := m.egressLimit(sb); got != capped {
			t.Errorf("egress limit %+v, want %+v", got, capped)
		}
		if got := storedLimit(t, m, sb.ID); got != capped {
			t.Errorf("stored limit %+v, want %+v", got, capped)
		}
	})
	t.Run("env", func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng)
		sb := mustClaim(t, m, testKey)
		env := types.Env{"SEEN": {Value: "yes"}}
		overlapPUTs(t, m, func() error { return m.SetEnv(t.Context(), sb.ID, env, "") })
		if got, err := m.Env(sb.ID, ""); err != nil || !got.Equal(env) {
			t.Errorf("env %v %v, want %v", got, err, env)
		}
		if got := journaled(t, m)[sb.ID].Env; !got.Equal(env) {
			t.Errorf("stored env %v, want %v", got, env)
		}
		if got := eng.guestEnvs[sb.VsockSocket]; got != string(env.GuestFile()) {
			t.Errorf("guest file %q, want %q", got, env.GuestFile())
		}
	})
	t.Run("tun disable", func(t *testing.T) {
		m, sb := tunClaim(t)
		overlapPUTs(t, m, func() error { return m.SetTun(t.Context(), sb.ID, new(false), nil) })
		if m.tunState(sb).On {
			t.Error("the tun is on after a disable that answered success")
		}
		if !journaled(t, m)[sb.ID].TunOff {
			t.Error("the journal has the tun on after a disable that answered success")
		}
	})
}

func TestAResizeWhoseJournalWriteFailsKeepsAPUTThatMeetsIt(t *testing.T) {
	env := types.Env{"KEY": {Value: "v", Guest: hostOnly}}
	for _, tc := range []struct {
		name string
		put  func(m *Manager, id string) error
		kept func(sb *types.Sandbox) bool
	}{
		{"cpu weight", func(m *Manager, id string) error { return m.SetCPUWeight(t.Context(), id, heavy) }, func(sb *types.Sandbox) bool { return sb.CPUWeight == heavy }},
		{"env", func(m *Manager, id string) error { return m.SetEnv(t.Context(), id, env, "") }, func(sb *types.Sandbox) bool { return sb.Env.Equal(env) }},
		{"tun disable", func(m *Manager, id string) error { return m.SetTun(t.Context(), id, new(false), nil) }, func(sb *types.Sandbox) bool { return sb.TunOff }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _, sb := hibernatedResizable(t)
			overlapWrites(t, m, "reshape", func() error { return m.Resize(t.Context(), sb.ID, types.SizeXLarge) }, func() error { return tc.put(m, sb.ID) })
			if got := journaled(t, m)[sb.ID]; got.Key != testKey || !tc.kept(got) {
				t.Errorf("journaled key %v with the change kept: %v, want the old size with the change", got.Key, tc.kept(got))
			}
			if got, _ := m.byID(sb.ID); got != sb || !tc.kept(got) {
				t.Errorf("held record is the old one: %v, with the change kept: %v", got == sb, tc.kept(got))
			}
		})
	}
}

func TestARenewThatMeetsAResizeWhoseJournalWriteFailsLandsOnTheRestoredRecord(t *testing.T) {
	for _, tt := range []struct {
		name   string
		healed bool
	}{
		{"its own journal write fails too", false},
		{"the journal is back for it", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newReplicaCluster(t)
			a := c.node(t, "a", t.TempDir(), keepAnHour)
			if err := a.SetPools(t.Context(), []config.PoolSpec{{PoolKey: xlargeKey}}); err != nil {
				t.Fatalf("add the xlarge pool: %v", err)
			}
			sb := mustClaim(t, a, testKey)
			replicateNow(t, a, sb)
			hibernateClaim(t, a, sb)
			deadline, lease, expire := sb.Deadline, sb.LeaseSeconds, sb.OnExpire
			restore := func() {
				if err := os.MkdirAll(filepath.Dir(a.store.path), 0o750); err != nil {
					t.Fatalf("restore the journal: %v", err)
				}
			}
			breakStore(t, a)
			a.store.writeMu.Lock()
			commit := sync.OnceFunc(a.store.writeMu.Unlock)
			defer commit()
			resized := goErr(func() error { return a.Resize(t.Context(), sb.ID, types.SizeXLarge) })
			waitLockWaiter(t, "pool.(*Manager).reshape")
			var granted time.Time
			renewed := goErr(func() (err error) {
				granted, err = a.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 2*time.Hour, types.ExpireArchive)
				return err
			})
			waitLockWaiter(t, "pool.(*Manager).Renew")
			a.mu.Lock()
			resume := sync.OnceFunc(a.mu.Unlock)
			defer resume()
			commit()
			waitLockWaiter(t, "pool.(*Manager).reshape", "pool.(*claimStore).commit")
			if tt.healed {
				restore()
			}
			resume()
			if err := <-resized; err == nil {
				t.Fatal("the resize succeeded with an unwritable journal")
			}
			if err := <-renewed; (err == nil) != tt.healed {
				t.Fatalf("the renew that met it: %v, want granted %v", err, tt.healed)
			}
			if tt.healed {
				deadline, lease, expire = granted, 7200, types.ExpireArchive
			}
			restore()
			waitFor(t, func() bool { return !a.store.recommitting.Load() })
			cur, _ := a.byID(sb.ID)
			if cur != sb {
				t.Error("the claim is not held by the restored record")
			}
			for name, got := range map[string]*types.Sandbox{"held": cur, "journaled": journaled(t, a)[sb.ID], "row": rowClaim(t, c, sb)} {
				if got.Key != testKey || got.LeaseSeconds != lease || got.OnExpire != expire || name != "row" && !got.Deadline.Equal(deadline) {
					t.Errorf("%s record: key %v, deadline %v, lease %d, on_expire %q, want the old size with deadline %v, lease %d and on_expire %q", name, got.Key, got.Deadline, got.LeaseSeconds, got.OnExpire, deadline, lease, expire)
				}
			}
		})
	}
}

func TestARenewThatWaitsForATransitionToReplaceItsRowHoldsNoRecordLock(t *testing.T) {
	c := newReplicaCluster(t)
	a := c.node(t, "a", t.TempDir(), keepAnHour)
	sb := mustClaim(t, a, testKey)
	replicateNow(t, a, sb)
	hibernateClaim(t, a, sb)
	sb.Transition.Lock()
	renewed := goErr(func() error {
		_, err := a.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 2*time.Hour, "")
		return err
	})
	waitLockWaiter(t, "pool.(*Manager).rewriteArchiveRow")
	free := make(chan struct{})
	go func() {
		a.recs.lockRec(sb.ID)()
		close(free)
	}()
	select {
	case <-free:
	case <-time.After(3 * time.Second):
		t.Error("the renew holds the claim's record lock while it waits for the transition")
	}
	sb.Transition.Unlock()
	if err := <-renewed; err != nil {
		t.Fatalf("renew: %v", err)
	}
	if got := rowClaim(t, c, sb).LeaseSeconds; got != 7200 {
		t.Errorf("row lease %d, want 7200", got)
	}
}

func TestARenewThatMeetsAnArchiveWakeWhoseJournalWriteFailsIsRefused(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	sb := archivedClaim(t, m, testKey)
	deadline := m.deadlineOf(sb)
	breakStore(t, m)
	m.store.writeMu.Lock()
	commit := sync.OnceFunc(m.store.writeMu.Unlock)
	defer commit()
	woken := goErr(func() error { return m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}) })
	waitLockWaiter(t, "pool.(*Manager).commitWake")
	m.mu.Lock()
	resume := sync.OnceFunc(m.mu.Unlock)
	defer resume()
	renewed := goErr(func() error {
		_, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 20*time.Hour, "")
		return err
	})
	waitLockWaiter(t, "pool.(*recordLocks).rlockRec")
	commit()
	waitLockWaiter(t, "pool.(*Manager).commitWake", "pool.(*claimStore).commit")
	if err := os.MkdirAll(filepath.Dir(m.store.path), 0o750); err != nil {
		t.Fatalf("restore the journal: %v", err)
	}
	resume()
	if err := <-woken; err == nil {
		t.Fatal("the wake succeeded with an unwritable journal")
	}
	if err := <-renewed; !errors.Is(err, ErrArchived) {
		t.Fatalf("the renew that met it: %v, want %v", err, ErrArchived)
	}
	waitFor(t, func() bool { return !m.store.recommitting.Load() })
	cur, _ := m.byID(sb.ID)
	for name, got := range map[string]*types.Sandbox{"held": cur, "journaled": journaled(t, m)[sb.ID]} {
		if got.ArchiveCk == "" || !got.Deadline.Equal(deadline) {
			t.Errorf("%s record: archived %v, deadline %v, want the archived claim with deadline %v", name, got.ArchiveCk != "", got.Deadline, deadline)
		}
	}
}

func TestARenewWhoseJournalWriteFailsLeavesAWakeThatMeetsItItsFreshLease(t *testing.T) {
	m := newTestManager(t, newFakeEngine(), config.PoolSpec{PoolKey: testKey, ArchiveAfterSeconds: 3600})
	sb := mustProvision(t, m, testKey, ClaimOptions{TTL: time.Hour})
	hibernateClaim(t, m, sb)
	expire(m, sb)
	breakStore(t, m)
	m.store.writeMu.Lock()
	commit := sync.OnceFunc(m.store.writeMu.Unlock)
	defer commit()
	renewed := goErr(func() error {
		_, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, 2*time.Hour, "")
		return err
	})
	waitFor(t, func() bool { return !m.store.synced() })
	woken := goErr(func() error { return m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}) })
	waitLockWaiter(t, "pool.(*Manager).commitTransition")
	m.mu.Lock()
	resume := sync.OnceFunc(m.mu.Unlock)
	defer resume()
	commit()
	waitLockWaiter(t, "pool.(*Manager).undoCommit")
	waitLockWaiter(t, "pool.(*Manager).wakeOrRead", "pool.(*claimStore).commit")
	if err := os.MkdirAll(filepath.Dir(m.store.path), 0o750); err != nil {
		t.Fatalf("restore the journal: %v", err)
	}
	resume()
	if err := <-renewed; err == nil {
		t.Fatal("the renew succeeded with an unwritable journal")
	}
	<-woken
	waitFor(t, func() bool { return !m.store.recommitting.Load() })
	cur, _ := m.byID(sb.ID)
	for name, got := range map[string]*types.Sandbox{"held": cur, "journaled": journaled(t, m)[sb.ID]} {
		if lease := time.Until(got.Deadline); got.HibernateSnap != "" || got.LeaseSeconds != 3600 || lease < 59*time.Minute || lease > time.Hour {
			t.Errorf("%s record: asleep %v, lease %v of %d s, want the woken claim with its hour again", name, got.HibernateSnap != "", lease, got.LeaseSeconds)
		}
	}
}

func overlapPUTs(t *testing.T, m *Manager, put func() error) {
	t.Helper()
	overlapWrites(t, m, "undoCommit", put, put)
}

func overlapWrites(t *testing.T, m *Manager, undo string, failing, kept func() error) {
	t.Helper()
	breakStore(t, m)
	m.store.writeMu.Lock()
	commit := sync.OnceFunc(m.store.writeMu.Unlock)
	defer commit()
	first := make(chan error, 1)
	go func() { first <- failing() }()
	waitFor(t, func() bool { return !m.store.synced() })

	m.mu.Lock()
	resume := sync.OnceFunc(m.mu.Unlock)
	defer resume()
	second := goErr(kept)
	waitLockWaiter(t, "pool.goErr")
	commit()
	waitLockWaiter(t, "pool.(*Manager)."+undo, "pool.(*claimStore).commit")
	if err := os.MkdirAll(filepath.Dir(m.store.path), 0o750); err != nil {
		t.Fatalf("restore the journal: %v", err)
	}
	resume()
	if err := <-first; err == nil {
		t.Fatal("the first call succeeded with an unwritable journal")
	}
	if err := <-second; err != nil {
		t.Fatalf("the call that met it: %v", err)
	}
	waitFor(t, func() bool { return !m.store.recommitting.Load() })
}

package pool

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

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

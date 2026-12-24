package pool

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestFailedLimitPUTKeepsAnIdenticalConcurrentPUT(t *testing.T) {
	t.Run("cpu weight", func(t *testing.T) {
		m := newTestManager(t, newFakeEngine())
		sb := mustClaim(t, m, testKey)
		overlapLimitPUTs(t, m, func() error { return m.SetCPUWeight(t.Context(), sb.ID, heavy) })
		runLiveness(t, m)
		assertWeight(t, m, sb, heavy)
	})
	t.Run("egress limit", func(t *testing.T) {
		m := newTestManager(t, newFakeEngine())
		sb := mustClaim(t, m, testKey)
		overlapLimitPUTs(t, m, func() error { return m.SetEgressLimit(t.Context(), sb.ID, capped) })
		if got := m.egressLimit(sb); got != capped {
			t.Errorf("egress limit %+v, want %+v", got, capped)
		}
		if got := storedLimit(t, m, sb.ID); got != capped {
			t.Errorf("stored limit %+v, want %+v", got, capped)
		}
	})
}

func overlapLimitPUTs(t *testing.T, m *Manager, put func() error) {
	t.Helper()
	breakStore(t, m)
	m.store.writeMu.Lock()
	commit := sync.OnceFunc(m.store.writeMu.Unlock)
	defer commit()
	first := make(chan error, 1)
	go func() { first <- put() }()
	waitFor(t, func() bool { return !m.store.synced() })

	m.mu.Lock()
	resume := sync.OnceFunc(m.mu.Unlock)
	defer resume()
	second := goErr(put)
	waitLockWaiter(t, "pool.goErr")
	commit()
	waitLockWaiter(t, "pool.(*Manager).undoCommit")
	if err := os.MkdirAll(filepath.Dir(m.store.path), 0o750); err != nil {
		t.Fatalf("restore the journal: %v", err)
	}
	resume()
	if err := <-first; err == nil {
		t.Fatal("the first PUT succeeded with an unwritable journal")
	}
	if err := <-second; err != nil {
		t.Fatalf("second PUT: %v", err)
	}
	waitFor(t, m.store.synced)
}

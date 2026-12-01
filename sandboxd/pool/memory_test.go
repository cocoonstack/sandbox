package pool

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/docker/go-units"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/store"
)

func TestMemoryLimitCrossings(t *testing.T) {
	tests := []struct {
		name  string
		limit config.MemoryLimit
		anon  int64
		swap  int64
		cache int64
		psi   string
		low   bool
	}{
		{name: "off", anon: 900 * units.GiB, psi: "99.00"},
		{name: "anon under", limit: config.MemoryLimit{Anon: "300G"}, anon: 299 * units.GiB, psi: "99.00"},
		{name: "anon at the limit", limit: config.MemoryLimit{Anon: "300G"}, anon: 300 * units.GiB, psi: "0.00"},
		{name: "anon over", limit: config.MemoryLimit{Anon: "300G"}, anon: 301 * units.GiB, psi: "0.00", low: true},
		{name: "pressure under", limit: config.MemoryLimit{PSISomeAvg10: 40}, anon: 900 * units.GiB, psi: "39.99"},
		{name: "pressure over", limit: config.MemoryLimit{PSISomeAvg10: 40}, psi: "40.01", low: true},
		{name: "either over", limit: config.MemoryLimit{Anon: "300G", PSISomeAvg10: 40}, anon: 10 * units.GiB, psi: "41.00", low: true},
		{name: "swapped anon counts", limit: config.MemoryLimit{Anon: "300G"}, anon: 250 * units.GiB, swap: 51 * units.GiB, psi: "0.00", low: true},
		{name: "resident and swapped under", limit: config.MemoryLimit{Anon: "300G"}, anon: 250 * units.GiB, swap: 49 * units.GiB, psi: "0.00"},
		{name: "swap-cached anon counts once", limit: config.MemoryLimit{Anon: "300G"}, anon: 250 * units.GiB, swap: 51 * units.GiB, cache: 40 * units.GiB, psi: "0.00"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := memoryManager(t, tt.limit)
			observeSignals(t, m, tt.anon, tt.swap, tt.cache, tt.psi)
			if got := m.pressure.memoryLow.Load(); got != tt.low {
				t.Errorf("memory low %v, want %v", got, tt.low)
			}
			if _, g := m.Info(); tt.limit.Anon != "" && int64(g.AnonBytes) != tt.anon+tt.swap-tt.cache {
				t.Errorf("anon gauge %d, want resident plus swapped less swap-cached %d", g.AnonBytes, tt.anon+tt.swap-tt.cache)
			}
		})
	}
}

func TestMemoryOverLimitRefusesClaimsUntilItFalls(t *testing.T) {
	m := memoryManager(t, config.MemoryLimit{Anon: "300G"})
	observeAnon(t, m, 301*units.GiB)

	if _, err := claimAny(t.Context(), m, testKey, ClaimOptions{TTL: time.Hour}); !errors.Is(err, ErrQuota) {
		t.Errorf("claim over the limit: %v, want ErrQuota", err)
	}
	if _, g := m.Info(); !g.AtCapacity || g.AtCapacityReason != "memory above limit" || !g.MemoryLow || g.AnonBytes != 301*units.GiB {
		t.Errorf("gauges %+v, want at capacity for memory with the anon bytes", g)
	}

	observeAnon(t, m, 299*units.GiB)
	if _, err := claimAny(t.Context(), m, testKey, ClaimOptions{TTL: time.Hour}); err != nil {
		t.Errorf("claim under the limit: %v", err)
	}
	if _, g := m.Info(); g.AtCapacity || g.MemoryLow {
		t.Errorf("gauges %+v, want no capacity block under the limit", g)
	}
}

func TestMemoryOverLimitKeepsFreeingAndOwnedWakesWorking(t *testing.T) {
	m := memoryManager(t, config.MemoryLimit{Anon: "300G"})
	sb := mustClaim(t, m, testKey)
	cred := Cred{Token: sb.Token}
	observeAnon(t, m, 301*units.GiB)

	if err := m.Hibernate(t.Context(), sb.ID, cred); err != nil {
		t.Errorf("hibernate over the limit: %v", err)
	}
	if err := m.Wake(t.Context(), sb.ID, cred); err != nil {
		t.Errorf("wake of an owned claim over the limit: %v", err)
	}
	ck, err := m.Checkpoint(t.Context(), sb.ID, cred, "", "")
	if err != nil {
		t.Fatalf("checkpoint over the limit: %v", err)
	}
	if _, err := m.ClaimCheckpoint(t.Context(), ck.ID, ClaimOptions{TTL: time.Hour}); !errors.Is(err, ErrQuota) {
		t.Errorf("checkpoint claim over the limit: %v, want ErrQuota", err)
	}
	if _, err := m.Fork(t.Context(), sb.ID, cred, 1, 0, "", ""); !errors.Is(err, ErrQuota) {
		t.Errorf("fork over the limit: %v, want ErrQuota", err)
	}
}

func TestMemoryOverLimitStillArchives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newTestManager(t, newFakeEngine(), archivePool(keepAnHour))
		sb := mustClaim(t, m, testKey)
		m.pressure.memoryLow.Store(true)

		backdate(m, sb, 5*time.Second)
		sweepIdle(t, m)
		m.archiveOnce(t.Context())
		waitFor(t, func() bool { return archivedCount(m) == 1 })
	})
}

func TestMemoryOverLimitAdvertisesNoPool(t *testing.T) {
	m := memoryManager(t, config.MemoryLimit{Anon: "300G"})
	p := m.pools[testKey]
	if _, listed := m.WarmCounts()[p.hash]; !listed {
		t.Fatal("pool unlisted under the limit")
	}
	observeAnon(t, m, 301*units.GiB)
	if n, listed := m.WarmCounts()[p.hash]; listed {
		t.Errorf("warm count %d over the limit, want the pool unlisted so peers route around the node", n)
	}
}

func TestMemoryOverLimitParksRefill(t *testing.T) {
	m := memoryManager(t, config.MemoryLimit{Anon: "300G"})
	p := m.pools[testKey]
	p.goldenDir, p.floor = "golden", 1
	refilling := func() int {
		m.mu.Lock()
		defer m.mu.Unlock()
		return p.refilling + len(p.warm)
	}
	observeAnon(t, m, 301*units.GiB)
	m.refillOnce(t.Context())
	if n := refilling(); n != 0 {
		t.Errorf("%d refills over the limit, want none", n)
	}
	observeAnon(t, m, 299*units.GiB)
	m.refillOnce(t.Context())
	if n := refilling(); n == 0 {
		t.Error("no refill under the limit")
	}
	waitPoolSettled(t, m, testKey)
}

func TestAnUnreadableSignalDoesNotHoldTheNodeLow(t *testing.T) {
	m := memoryManager(t, config.MemoryLimit{Anon: "300G", PSISomeAvg10: 40})
	observeAnon(t, m, 301*units.GiB)
	if !m.pressure.memoryLow.Load() || !m.pressure.memoryReadFailed.Load() {
		t.Errorf("anon over with no PSI: low %v, failed %v, want both set", m.pressure.memoryLow.Load(), m.pressure.memoryReadFailed.Load())
	}

	observeAnon(t, m, 299*units.GiB)
	if m.pressure.memoryLow.Load() {
		t.Error("anon under with no PSI left the node low")
	}

	observeSignals(t, m, 299*units.GiB, 0, 0, "0.00")
	if m.pressure.memoryLow.Load() || m.pressure.memoryReadFailed.Load() {
		t.Errorf("after the read recovered: low %v, failed %v, want both clear", m.pressure.memoryLow.Load(), m.pressure.memoryReadFailed.Load())
	}
}

func TestRemovingTheMemoryLimitClearsTheState(t *testing.T) {
	m := memoryManager(t, config.MemoryLimit{Anon: "300G"})
	observeAnon(t, m, 301*units.GiB)

	editView(m, func(v *configView) { v.memoryAnon = 0 })
	m.pressure.checkMemory(t.Context(), m.view.Load(), m.procDir)
	if _, g := m.Info(); g.MemoryLow || g.AnonBytes != 0 {
		t.Errorf("gauges %+v, want no memory state with the limit off", g)
	}
}

func TestMemorySignalsParseTheHostProc(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("proc files exist on linux only")
	}
	if anon, err := readAnonBytes("/proc"); err != nil || anon <= 0 {
		t.Errorf("anon %d, err %v, want a positive size", anon, err)
	}
	if _, err := os.Stat("/proc/pressure/memory"); err != nil {
		t.Skipf("kernel has no PSI: %v", err)
	}
	if _, err := readPSISomeAvg10("/proc"); err != nil {
		t.Errorf("read PSI: %v", err)
	}
}

func TestAnArchivedWakeOnASqueezedOwnerMovesToAPeerWithRoom(t *testing.T) {
	c := newFailoverCluster(t)
	a := c.node(t, "a", t.TempDir(), keepAnHour)
	b := c.node(t, "b", t.TempDir(), keepAnHour)
	free := c.node(t, "c", t.TempDir(), keepAnHour)
	sb := mustClaim(t, a, testKey)
	mustArchive(t, a, sb)
	a.pressure.memoryLow.Store(true)
	b.pressure.memoryLow.Store(true)
	if err := wakeClaim(t, a, sb); !errors.Is(err, ErrUnknownSandbox) {
		t.Fatalf("wake on a squeezed owner: %v, want ErrUnknownSandbox once a peer took it", err)
	}
	if rec, _, _ := c.reg.Get(t.Context(), sb.ID); rec.Owner != "c" || rec.Consumed {
		t.Fatalf("row owner %q consumed %v, want c, the peer with room, holding it", rec.Owner, rec.Consumed)
	}
	if _, held := b.byID(sb.ID); held {
		t.Error("the squeezed peer adopted the claim for a wake")
	}
	if err := wakeClaim(t, free, sb); err != nil {
		t.Fatalf("wake on the peer with room: %v", err)
	}
	if got := a.Counters(); got.WakesRefusedMemory != 1 || got.WakeHandoffs != 1 {
		t.Errorf("owner counters memory %d hand-offs %d, want 1 1", got.WakesRefusedMemory, got.WakeHandoffs)
	}
}

func TestAnArchivedWakeNoPeerAdoptsRunsOnTheSqueezedOwner(t *testing.T) {
	c := newFailoverCluster(t)
	a, b := c.pair(t)
	sb, second := mustClaim(t, a, testKey), mustClaim(t, a, testKey)
	mustArchive(t, a, sb)
	mustArchive(t, a, second)
	a.pressure.memoryLow.Store(true)
	b.pressure.memoryLow.Store(true)
	if err := wakeClaim(t, a, sb); err != nil {
		t.Fatalf("wake with every node squeezed: %v, want it woken on the owner", err)
	}
	if _, held := b.byID(sb.ID); held {
		t.Error("the squeezed peer adopted the claim for a wake")
	}
	if got := a.Counters(); got.WakesRefusedMemory != 1 || got.WakeMemoryFallbacks != 1 || got.WakeHandoffs != 0 {
		t.Errorf("owner counters memory %d fallbacks %d hand-offs %d, want 1 1 0", got.WakesRefusedMemory, got.WakeMemoryFallbacks, got.WakeHandoffs)
	}
	editView(a, func(v *configView) { v.maxRunning = 1 })
	if err := wakeClaim(t, a, second); !errors.Is(err, ErrQuota) || !strings.Contains(err.Error(), "running claims") {
		t.Errorf("fallback wake at max_running: %v, want the running cap to refuse it", err)
	}
}

func TestAFallbackWakeCountsOnlyOnceItWakes(t *testing.T) {
	c := newFailoverCluster(t)
	a, b := c.pair(t)
	sb := mustClaim(t, a, testKey)
	mustArchive(t, a, sb)
	a.pressure.memoryLow.Store(true)
	b.pressure.memoryLow.Store(true)
	failing := &failingFetchStore{Store: a.ckpts}
	failing.fail.Store(true)
	a.ckpts = failing
	if err := wakeClaim(t, a, sb); err == nil {
		t.Fatal("fallback wake with a failing fetch succeeded")
	}
	if got := a.Counters().WakeMemoryFallbacks; got != 0 {
		t.Errorf("fallbacks %d after a failed wake, want 0", got)
	}
	failing.fail.Store(false)
	if err := wakeClaim(t, a, sb); err != nil {
		t.Fatalf("fallback wake retried: %v", err)
	}
	if got := a.Counters(); got.WakeMemoryFallbacks != 1 || got.Unarchives != 1 {
		t.Errorf("fallbacks %d unarchives %d after the retry, want 1 1", got.WakeMemoryFallbacks, got.Unarchives)
	}
}

func TestASqueezedNodeAdoptsForRecoveryButNotForAWake(t *testing.T) {
	c := newFailoverCluster(t)
	a, b := c.pair(t)
	sb := mustClaim(t, a, testKey)
	mustArchive(t, a, sb)
	c.expire("a")
	a.Drain(t.Context())
	b.pressure.memoryLow.Store(true)
	if adopted, err := b.Adopt(t.Context(), sb.ID, Cred{Token: sb.Token}, true); err != nil || adopted {
		t.Fatalf("adopt for a wake on a squeezed node: %v %v, want refused", adopted, err)
	}
	mustAdopt(t, b, sb, "adopt on a squeezed node outside a wake")
}

func TestASqueezedNodeStillWakesWhatCannotMove(t *testing.T) {
	c := newFailoverCluster(t)
	a := c.node(t, "a", t.TempDir(), keepAnHour)
	slept := mustClaim(t, a, testKey)
	hibernateClaim(t, a, slept)
	a.pressure.memoryLow.Store(true)
	if err := wakeClaim(t, a, slept); err != nil {
		t.Errorf("wake of a hibernated claim on a squeezed node: %v, want it admitted since its snapshot is local", err)
	}

	local := newFailoverCluster(t)
	local.noArchives = true
	n := local.node(t, "n", t.TempDir(), keepAnHour)
	archived := mustClaim(t, n, testKey)
	mustArchive(t, n, archived)
	n.pressure.memoryLow.Store(true)
	if err := wakeClaim(t, n, archived); err != nil {
		t.Errorf("archived wake on a squeezed node without failover: %v, want it admitted since no peer can adopt", err)
	}
	if a.Counters().WakesRefusedMemory+n.Counters().WakesRefusedMemory != 0 {
		t.Error("a wake that cannot move was counted as refused for memory")
	}
}

func memoryManager(t *testing.T, limit config.MemoryLimit) *Manager {
	t.Helper()
	cfg := &config.Config{DataDir: t.TempDir(), MemoryLimit: &limit, Pools: []config.PoolSpec{{PoolKey: testKey}}}
	m := mustManager(t, cfg, newFakeEngine())
	m.procDir = t.TempDir()
	if err := os.Mkdir(filepath.Join(m.procDir, "pressure"), 0o750); err != nil {
		t.Fatalf("setup proc dir: %v", err)
	}
	return m
}

func observeSignals(t *testing.T, m *Manager, anon, swap, cache int64, psi string) {
	t.Helper()
	pressure := "some avg10=" + psi + " avg60=0.00 avg300=0.00 total=12\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=3\n"
	if err := os.WriteFile(filepath.Join(m.procDir, "pressure", "memory"), []byte(pressure), 0o600); err != nil {
		t.Fatalf("write pressure file: %v", err)
	}
	observeMeminfo(t, m, anon, swap, cache)
}

func observeAnon(t *testing.T, m *Manager, anon int64) {
	t.Helper()
	observeMeminfo(t, m, anon, 0, 0)
}

func observeMeminfo(t *testing.T, m *Manager, anon, swap, cache int64) {
	t.Helper()
	kb := func(n int64) string { return strconv.FormatInt(n/units.KiB, 10) }
	meminfo := "MemTotal:       395136616 kB\nMemFree:         1234 kB\nAnonPages:      " + kb(anon) + " kB\nMapped:         4321 kB\nSwapCached:     " + kb(cache) + " kB\nSwapTotal:      " + kb(64*units.GiB) + " kB\nSwapFree:       " + kb(64*units.GiB-swap) + " kB\nAnonHugePages:  77 kB\n"
	if err := os.WriteFile(filepath.Join(m.procDir, "meminfo"), []byte(meminfo), 0o600); err != nil {
		t.Fatalf("write meminfo: %v", err)
	}
	m.pressure.checkMemory(t.Context(), m.view.Load(), m.procDir)
}

type failingFetchStore struct {
	store.Store
	fail atomic.Bool
}

func (f *failingFetchStore) Fetch(ctx context.Context, id string) (string, []byte, string, error) {
	if f.fail.Load() {
		return "", nil, "", errors.New("fetch failed")
	}
	return f.Store.Fetch(ctx, id)
}

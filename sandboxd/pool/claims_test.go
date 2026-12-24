package pool

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestRecommitKeepsOneRetrierWhileWritesFail(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	sb := mustClaim(t, m, testKey)
	dir := filepath.Join(t.TempDir(), "absent")
	m.store.path = filepath.Join(dir, "claims.json")

	before := recommitGoroutines(t)
	for range 50 {
		m.mu.Lock()
		snap := m.store.set(sb)
		m.mu.Unlock()
		m.store.recommit(t.Context(), snap)
	}
	if n := recommitGoroutines(t) - before; n > 1 || !m.store.recommitting.Load() {
		t.Fatalf("%d new retriers for 50 failed persists, want one", n)
	}

	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	waitFor(t, func() bool {
		_, err := os.Stat(m.store.path)
		return err == nil && !m.store.recommitting.Load()
	})
}

func TestRecommitDrainsAChangeItWasTooBusyToSee(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	sb := mustClaim(t, m, testKey)
	m.store.path = filepath.Join(t.TempDir(), "claims.json")
	fifo := m.store.path + ".tmp"
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	change := func() claimSnapshot {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.store.set(sb)
	}

	m.store.recommit(t.Context(), change())
	waitFor(t, func() bool {
		if m.store.writeMu.TryLock() {
			m.store.writeMu.Unlock()
			return false
		}
		return true
	})
	m.store.recommit(t.Context(), change())

	r, err := os.Open(fifo)
	if err != nil {
		t.Fatalf("open fifo: %v", err)
	}
	_, _ = io.Copy(io.Discard, r)
	_ = r.Close()
	waitFor(t, func() bool { return !m.store.recommitting.Load() && !m.store.pending(m.store.mark()) })
}

func TestClaimStoreRoundTripsWithoutLeavingATempFile(t *testing.T) {
	dataset := []types.Volume{{Name: "dataset-a", Mount: "/datasets/a"}}
	claims := map[string]*types.Sandbox{
		"sb_a": {ID: "sb_a", VMName: "sbx-1", Key: testKey, Token: "t1", Deadline: time.Now().Add(time.Minute).UTC(), ClaimedAt: time.Now().Add(-time.Minute).UTC(), ClaimRef: "ns/workload", Metadata: types.Metadata{"team": "a"}, OnExpire: types.ExpireArchive, Volumes: dataset, VolumesWant: dataset, VsockSocket: "/v/1"},
		"sb_b": {ID: "sb_b", VMName: "sbx-2", Key: testKey, Token: "t2", ImageID: "sha256:aaaa"},
		"sb_c": {ID: "sb_c", VMName: "sbx-3", Key: testKey, TunAddr: netip.MustParseAddr("240.0.0.7"), TunOff: true, TunProfile: "res", TunBytes: 1 << 33},
	}
	for _, fsync := range []bool{false, true} {
		s := newClaimStore(t.TempDir(), fsync)
		if err := s.save(claims); err != nil {
			t.Fatalf("save (sync=%v): %v", fsync, err)
		}
		got, err := newClaimStore(filepath.Dir(s.path), false).load()
		if err != nil {
			t.Fatalf("load (sync=%v): %v", fsync, err)
		}
		if !reflect.DeepEqual(got, claims) {
			t.Errorf("sync=%v: got %+v, want %+v", fsync, got, claims)
		}
		if _, err := os.Stat(s.path + ".tmp"); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("sync=%v: temp file left behind: %v", fsync, err)
		}
	}
}

func TestClaimStoreSnapshotDetachesVolumes(t *testing.T) {
	s := newClaimStore(t.TempDir(), false)
	sb := &types.Sandbox{ID: "sb_a", Volumes: []types.Volume{{Name: "dataset-a", Mount: "/datasets/a"}}, VolumesWant: []types.Volume{{Name: "dataset-b", Mount: "/datasets/b"}}}
	snap := s.set(sb)
	sb.Volumes[0].Mount = "/mutated"
	sb.VolumesWant[0].Mount = "/mutated-wanted"
	if err := s.commit(snap); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := newClaimStore(filepath.Dir(s.path), false).load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	loaded := got[sb.ID]
	if loaded == nil {
		t.Fatal("detached snapshot omitted claim")
	}
	if !slices.Equal(loaded.Volumes, []types.Volume{{Name: "dataset-a", Mount: "/datasets/a"}}) {
		t.Errorf("volumes %v, want detached snapshot", loaded.Volumes)
	}
	if !slices.Equal(loaded.VolumesWant, []types.Volume{{Name: "dataset-b", Mount: "/datasets/b"}}) {
		t.Errorf("wanted volumes %v, want detached snapshot", loaded.VolumesWant)
	}
}

func TestClaimRowOmitsUnsetFlags(t *testing.T) {
	raw, err := encodeRow(new(dtoOf(&types.Sandbox{ID: "sb_1", VMName: "vm"})))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	for _, flag := range []string{"reader_safe", "no_egress", "tun_addr", "tun_off", "tun_profile", "tun_bytes", "cpu_weight"} {
		if strings.Contains(string(raw), flag) {
			t.Errorf("row %s carries the unset flag %s", raw, flag)
		}
	}
}

func TestClaimStoreLoadsAMissingFileAsEmpty(t *testing.T) {
	got, err := newClaimStore(t.TempDir(), false).load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("got %d entries, want 0", len(got))
	}
}

func TestClaimStoreRefusesACorruptFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "claims.json"), []byte("{oops"), 0o600); err != nil {
		t.Fatalf("setup: %v", err)
	}

	if _, err := newClaimStore(dir, false).load(); err == nil {
		t.Error("load succeeded on corrupt file")
	}
}

func TestClaimStoreCommitCoalesces(t *testing.T) {
	s := newClaimStore(t.TempDir(), false)
	older := s.set(&types.Sandbox{ID: "sb_a"})
	newer := s.set(&types.Sandbox{ID: "sb_b"})
	if err := s.commit(newer); err != nil {
		t.Fatalf("commit newer: %v", err)
	}
	if err := s.commit(older); err != nil {
		t.Fatalf("commit older: %v", err)
	}
	if got, err := newClaimStore(filepath.Dir(s.path), false).load(); err != nil || len(got) != 2 {
		t.Errorf("stale snapshot overwrote the newer state: %d claims (%v), want 2", len(got), err)
	}
}

func TestClaimStoreIncrementalProjection(t *testing.T) {
	s := newClaimStore(t.TempDir(), false)
	a := &types.Sandbox{ID: "sb_a", VMName: "sbx-1", Key: testKey}
	b := &types.Sandbox{ID: "sb_b", VMName: "sbx-2", Key: testKey}
	if err := s.commit(s.set(a, b)); err != nil {
		t.Fatalf("commit set: %v", err)
	}
	a.HibernateSnap = "snap-a"
	if err := s.commit(s.set(a)); err != nil {
		t.Fatalf("commit update: %v", err)
	}
	got, err := newClaimStore(filepath.Dir(s.path), false).load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 2 || got["sb_a"].HibernateSnap != "snap-a" || got["sb_b"].VMName != "sbx-2" {
		t.Fatalf("after incremental update: %+v", got)
	}
	if delErr := s.commit(s.del("sb_a")); delErr != nil {
		t.Fatalf("commit del: %v", delErr)
	}
	if got, err = newClaimStore(filepath.Dir(s.path), false).load(); err != nil || len(got) != 1 || got["sb_b"] == nil {
		t.Fatalf("after del: %+v, %v", got, err)
	}
	if resetErr := s.commit(s.reset(map[string]*types.Sandbox{"sb_c": {ID: "sb_c", Key: testKey}})); resetErr != nil {
		t.Fatalf("commit reset: %v", resetErr)
	}
	if got, err = newClaimStore(filepath.Dir(s.path), false).load(); err != nil || len(got) != 1 || got["sb_c"] == nil {
		t.Fatalf("after reset: %+v, %v", got, err)
	}
}

func TestClaimStoreMarkRepersists(t *testing.T) {
	s := newClaimStore(t.TempDir(), false)
	s.set(&types.Sandbox{ID: "sb_a", Key: testKey})
	if s.synced() {
		t.Fatal("synced with an unwritten change")
	}
	if err := s.commit(s.mark()); err != nil {
		t.Fatalf("commit mark: %v", err)
	}
	if !s.synced() {
		t.Error("not synced after flushing the mark")
	}
	if got, err := newClaimStore(filepath.Dir(s.path), false).load(); err != nil || len(got) != 1 {
		t.Errorf("after mark flush: %+v, %v", got, err)
	}
}

func TestClaimStoreConcurrentCommits(t *testing.T) {
	s := newClaimStore(t.TempDir(), false)
	sb := &types.Sandbox{ID: "sb_a"}
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() { _ = s.commit(s.set(sb)) })
	}
	wg.Wait()
	if got, err := newClaimStore(filepath.Dir(s.path), false).load(); err != nil || len(got) != 1 {
		t.Fatalf("after concurrent commits: %+v, %v", got, err)
	}
}

func TestClaimsFileMatchesGolden(t *testing.T) {
	sb, seen := goldenClaim()
	s := newClaimStore(t.TempDir(), false)
	if err := s.commit(s.setSeen(map[string]*types.Sandbox{sb.ID: sb}, seen)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := os.ReadFile(s.path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	want, err := os.ReadFile(filepath.Join("testdata", "claims.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("claims.json drifted from the golden:\n got %s\nwant %s", got, want)
	}
	loaded, err := newClaimStore("testdata", false).load()
	if err != nil {
		t.Fatalf("load golden: %v", err)
	}
	back := loaded[sb.ID]
	if back == nil || len(loaded) != 1 || !reflect.DeepEqual(dtoOf(back), dtoOf(sb)) || !back.SeenAtShutdown.Equal(seen) {
		t.Fatalf("golden decodes to %+v, want %+v", back, sb)
	}
}

func recommitGoroutines(t *testing.T) int {
	t.Helper()
	var profile bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&profile, 1); err != nil {
		t.Fatalf("goroutine profile: %v", err)
	}
	n := 0
	for record := range strings.SplitSeq(profile.String(), "\n\n") {
		if !strings.Contains(record, "(*claimStore).recommit.func1") {
			continue
		}
		for line := range strings.SplitSeq(record, "\n") {
			if count, _, ok := strings.Cut(line, " @ "); ok {
				if c, err := strconv.Atoi(count); err == nil {
					n += c
					break
				}
			}
		}
	}
	return n
}

func goldenClaim() (*types.Sandbox, time.Time) {
	at := time.Date(2026, 11, 28, 1, 2, 3, 4, time.UTC)
	guest := false
	sb := &types.Sandbox{
		ID: "sb_golden", VMName: "sbx-golden", Key: testKey, Token: "tok", TokenSHA256: "sum",
		Deadline: at.Add(time.Hour), ClaimedAt: at, LeaseSeconds: 3600, Layer: types.LayerPooled,
		PolicySource: types.PoolKey{Template: "src", Net: types.NetEgress, Size: types.SizeLarge}, NoEgress: true,
		Tenant: "acme", EgressClass: "desk", ClaimRef: "ref-1", Metadata: types.Metadata{"team": "infra"}, OnExpire: types.ExpireArchive,
		Volumes:     []types.Volume{{Name: "data", Mount: "/data", Mode: types.VolumeModeRW, AttachOnly: true}},
		VolumesWant: []types.Volume{{Name: "data", Mount: "/data", Mode: types.VolumeModeRW, AttachOnly: true}, {Name: "more"}},
		Env: types.Env{"API_KEY": {Value: "secret", Guest: &guest, Inject: &types.EnvInject{
			Hosts: []string{"api.example.com"}, Header: "Authorization", Query: "key", Body: true, Placeholder: "PH",
		}, Missing: true}},
		VsockSocket: "/run/vsock", TAP: "tap0", TunAddr: netip.MustParseAddr("100.64.0.2"), TunOff: true, TunProfile: "eu",
		TunBytes: 42, EgressLimit: types.EgressLimit{TxBytesPerSecond: 1, RxBytesPerSecond: 2}, CPUWeight: 500,
		HibernateSnap: "hib", PendingSnap: "pend", SaveSnap: "save", ReaderSafe: true,
		ArchiveCk: "ck-a", ArchiveEpoch: 7, ArchivePending: "ck-p", ReplicaCk: "ck-r", ReplicaPending: "ck-rp", ReplicaAt: at.Add(time.Minute),
		FromCheckpoint: "ck-from", ImageID: "img", Restarts: 3, RestartedAt: at.Add(2 * time.Minute), BootID: "boot",
		RebootPending: true, Failed: "vmm exited", MoveOut: &types.MoveOut{Epoch: 9, Series: "ser", Addr: "10.0.0.1:1", To: "node-b"},
		MoveIn: true, ColdBooting: true,
	}
	sb.Hold()
	return sb, at.Add(3 * time.Minute)
}

package pool

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/egress"
	"github.com/cocoonstack/sandbox/sandboxd/engine"
	"github.com/cocoonstack/sandbox/sandboxd/outbound"
	"github.com/cocoonstack/sandbox/sandboxd/outbound/outboundtest"
	"github.com/cocoonstack/sandbox/sandboxd/tenants"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestClaimEnvFeedsTheLiveProxysSecrets(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Header.Get("Authorization"))
	}))
	t.Cleanup(origin.Close)
	host := outboundtest.Hostname(t, origin.URL)

	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	pol := &egress.Policy{Allow: []egress.Rule{
		{Host: host, Methods: []string{http.MethodGet}, Secret: "gh"},
		{Host: host, Secret: "gw"},
	}}
	m := envManager(t, eng, t.TempDir(), config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: pol})
	withOutbound(t, m, func(o *outbound.Options) { o.Dial = (&net.Dialer{}).DialContext })
	refillWarmVM(t, m)

	sb, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{Env: types.Env{"GH_TOKEN": {Value: "Bearer claim", Guest: hostOnly}}})
	if err != nil {
		t.Fatalf("ClaimWarm: %v", err)
	}
	client := outboundtest.EgressClient(engine.DoorPath(sb.VsockSocket, engine.EgressPort))
	send := func(method string) string {
		t.Helper()
		req, _ := http.NewRequestWithContext(t.Context(), method, origin.URL+"/", nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return string(body)
	}

	if got := send(http.MethodGet); got != "Bearer claim" {
		t.Errorf("claim env over the node's value: injected %q, want Bearer claim", got)
	}
	if got := send(http.MethodPost); got != "" {
		t.Errorf("claim-only secret with no env: injected %q, want nothing", got)
	}
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"gw": {Value: "Bearer own", Guest: hostOnly}}, ""); err != nil {
		t.Fatalf("SetEnv: %v", err)
	}
	if got := send(http.MethodGet); got != "node-gh" {
		t.Errorf("after the claim env was dropped: injected %q, want the node's node-gh", got)
	}
	if got := send(http.MethodPost); got != "Bearer own" {
		t.Errorf("after SetEnv: injected %q, want Bearer own on the live proxy", got)
	}
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"gw": {Value: "Bearer visible"}}, ""); err != nil {
		t.Fatalf("SetEnv guest entry: %v", err)
	}
	if got := send(http.MethodPost); got != "" {
		t.Errorf("a guest entry fed a secret: injected %q, want nothing", got)
	}
}

func TestGuestEnvIsWrittenOnlyWhenAClaimCarriesIt(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	bare, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Env: types.Env{"KEY": {Value: "k", Guest: hostOnly}}})
	if err != nil {
		t.Fatalf("host-only claim: %v", err)
	}
	guest, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Env: types.Env{
		"B":      {Value: `a "quoted" $HOME \ path`},
		"A":      {Value: "plain"},
		"SECRET": {Value: "never-in-guest", Guest: hostOnly},
	}})
	if err != nil {
		t.Fatalf("guest claim: %v", err)
	}
	if _, wrote := eng.guestEnvs[bare.VsockSocket]; wrote {
		t.Errorf("a claim with no guest entries wrote %q", eng.guestEnvs[bare.VsockSocket])
	}
	want := "A=\"plain\"\nB=\"a \\\"quoted\\\" \\$HOME \\\\ path\"\n"
	if got := eng.guestEnvs[guest.VsockSocket]; got != want {
		t.Errorf("guest env file %q, want %q", got, want)
	}
}

func TestInheritedGuestsGetTheirEnvFileReplaced(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	src := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"SRC": {Value: "s"}, "HOST": {Value: "h", Guest: hostOnly}}})
	children := mustFork(t, m, src, 1, time.Hour, "", "")
	ckpt := mustCheckpoint(t, m, src, "", "")
	bare, err := m.ClaimCheckpoint(t.Context(), ckpt.ID, ClaimOptions{TTL: time.Hour})
	if err != nil {
		t.Fatalf("branch: %v", err)
	}
	own, err := m.ClaimCheckpoint(t.Context(), ckpt.ID, ClaimOptions{TTL: time.Hour, Env: types.Env{"BRANCH": {Value: "b"}}})
	if err != nil {
		t.Fatalf("branch with env: %v", err)
	}
	for name, sb := range map[string]*types.Sandbox{"fork child": children[0], "bare branch": bare} {
		got, wrote := eng.guestEnvs[sb.VsockSocket]
		if sb.Env != nil || !wrote || got != "" {
			t.Errorf("%s: env %v, file written=%t %q, want no env and an emptied file", name, sb.Env, wrote, got)
		}
	}
	if got := eng.guestEnvs[own.VsockSocket]; got != "BRANCH=\"b\"\n" {
		t.Errorf("branch with env wrote %q, want only its own entry", got)
	}
}

func TestClonesOfASourceWhoseRemovedEntryNeverReachedItsGuestGetAnEmptiedFile(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	src := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"SRC": {Value: "s"}}})
	writeErr := errors.New("guest write failed")
	eng.edit(func() { eng.guestEnvErr = writeErr })
	if err := m.SetEnv(t.Context(), src.ID, nil, ""); !errors.Is(err, writeErr) {
		t.Fatalf("clear with a failed guest write: %v, want %v", err, writeErr)
	}
	eng.edit(func() { eng.guestEnvErr = nil })
	children := mustFork(t, m, src, 1, time.Hour, "", "")
	ckpt := mustCheckpoint(t, m, src, "", "")
	branch, err := m.ClaimCheckpoint(t.Context(), ckpt.ID, ClaimOptions{TTL: time.Hour})
	if err != nil {
		t.Fatalf("branch: %v", err)
	}
	for name, sb := range map[string]*types.Sandbox{"fork child": children[0], "branch": branch} {
		if got, wrote := eng.guestEnvs[sb.VsockSocket]; !wrote || got != "" {
			t.Errorf("%s: file written=%t %q, want an emptied file", name, wrote, got)
		}
	}
}

func TestSourcesWithoutGuestEnvCostTheirClonesNoWrite(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	src := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"HOST": {Value: "h", Guest: hostOnly}}})
	mustFork(t, m, src, 2, time.Hour, "", "")
	ckpt := mustCheckpoint(t, m, src, "", "")
	if _, err := m.ClaimCheckpoint(t.Context(), ckpt.ID, ClaimOptions{TTL: time.Hour}); err != nil {
		t.Fatalf("branch: %v", err)
	}
	key, _ := mustPromote(t, m, src, "tpl:env", "")
	if _, err := m.ClaimProvision(t.Context(), key, ClaimOptions{}); err != nil {
		t.Fatalf("template claim: %v", err)
	}
	if ckpt.GuestEnv || len(eng.guestEnvs) != 0 {
		t.Errorf("checkpoint guest_env=%t, guest writes %v, want none for a source without guest entries", ckpt.GuestEnv, eng.guestEnvs)
	}
}

func TestATemplateCloneReplacesItsSourcesGuestEnv(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	src := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"SRC": {Value: "s"}}})
	key, _ := mustPromote(t, m, src, "tpl:env", "")
	clone, err := m.ClaimProvision(t.Context(), key, ClaimOptions{})
	if err != nil {
		t.Fatalf("template claim: %v", err)
	}
	if got, wrote := eng.guestEnvs[clone.VsockSocket]; !wrote || got != "" {
		t.Errorf("template clone file written=%t %q, want an emptied file", wrote, got)
	}
}

func TestAHostOnlyChangeLeavesTheGuestFileAlone(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"G": {Value: "g"}, "H": {Value: "1", Guest: hostOnly}}})
	delete(eng.guestEnvs, sb.VsockSocket)
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "g"}, "H": {Value: "2", Guest: hostOnly}}, ""); err != nil {
		t.Fatalf("host-only rotation: %v", err)
	}
	if got, wrote := eng.guestEnvs[sb.VsockSocket]; wrote {
		t.Errorf("a host-only rotation rewrote the guest file %q", got)
	}
}

func TestAFailedClearIsRepairedByResendingIt(t *testing.T) {
	for _, tt := range []struct {
		name  string
		patch types.EnvPatch
	}{
		{"put", nil},
		{"remove", types.EnvPatch{"G": nil}},
		{"host-only", types.EnvPatch{"G": {Value: "h", Guest: hostOnly}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := envManager(t, eng, t.TempDir())
			sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"G": {Value: "g"}}})
			sock := lockedVsock(m, sb)
			write := func() error { return m.SetEnv(t.Context(), sb.ID, nil, "") }
			if tt.patch != nil {
				write = func() error { return m.PatchEnv(t.Context(), sb.ID, tt.patch, "") }
			}
			writeErr := errors.New("guest write failed")
			eng.guestEnvErr = writeErr
			for range 2 {
				if err := write(); !errors.Is(err, writeErr) {
					t.Fatalf("clear with a failed guest write: %v, want %v", err, writeErr)
				}
			}
			eng.guestEnvErr = nil
			seq := m.store.mark().seq
			if err := write(); err != nil {
				t.Fatalf("resent clear: %v", err)
			}
			if got := eng.guestEnvs[sock]; got != "" || m.store.mark().seq != seq {
				t.Errorf("resent clear left guest env %q and journal seq %d, want empty env and seq %d", got, m.store.mark().seq, seq)
			}
		})
	}
}

func TestSetEnvChecksOwnershipAndPersistsAcrossARestart(t *testing.T) {
	eng := newFakeEngine()
	dataDir := t.TempDir()
	m := envManager(t, eng, dataDir)
	sb := mustProvision(t, m, testKey, ClaimOptions{Tenant: "acme", Env: types.Env{"gw": {Value: "Bearer a", Guest: hostOnly}}})
	next := types.Env{"gw": {Value: "Bearer b", Guest: hostOnly}, "SEEN": {Value: "yes"}}
	if err := m.SetEnv(t.Context(), sb.ID, next, "other"); !errors.Is(err, ErrUnknownSandbox) {
		t.Errorf("another tenant: %v, want ErrUnknownSandbox", err)
	}
	if _, err := m.Env(sb.ID, "other"); !errors.Is(err, ErrUnknownSandbox) {
		t.Errorf("another tenant's read: %v, want ErrUnknownSandbox", err)
	}
	if err := m.SetEnv(t.Context(), "sb_missing", nil, ""); !errors.Is(err, ErrUnknownSandbox) {
		t.Errorf("unknown id: %v, want ErrUnknownSandbox", err)
	}
	if err := m.SetEnv(t.Context(), sb.ID, next, "acme"); err != nil {
		t.Fatalf("owning tenant: %v", err)
	}
	read, err := m.Env(sb.ID, "acme")
	if err != nil || read["gw"].Value != "" || read["gw"].InGuest() || read["SEEN"].Value != "yes" {
		t.Errorf("read %+v %v, want the host-only value dropped and the guest one served", read, err)
	}

	m2 := envManager(t, eng, dataDir)
	if err := m2.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	m2.mu.Lock()
	got := m2.claimed[sb.ID].Env
	m2.mu.Unlock()
	if !got.Equal(next) {
		t.Errorf("env after restart %v, want the last set", got)
	}
	if err := m2.SetEnv(t.Context(), sb.ID, types.Env{}, ""); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if claims, _ := newClaimStore(dataDir, false).load(); claims[sb.ID].Env != nil {
		t.Errorf("journal still holds %v after a clear", claims[sb.ID].Env)
	}
	if got := eng.guestEnvs[sb.VsockSocket]; got != "" {
		t.Errorf("clearing left the guest file %q", got)
	}
}

func TestSetEnvRollsBackOnPersistFailure(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	sb := mustClaim(t, m, testKey)
	kept := types.Env{"A": {Value: "1"}}
	if err := m.SetEnv(t.Context(), sb.ID, kept, ""); err != nil {
		t.Fatalf("set env: %v", err)
	}
	breakStore(t, m)
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"A": {Value: "2"}}, ""); err == nil {
		t.Fatal("set env reported success while the claim store was unwritable")
	}
	if got, err := m.Env(sb.ID, ""); err != nil || !got.Equal(kept) {
		t.Errorf("env %v, %v after a failed persist, want %v", got, err, kept)
	}
	healStore(t, m)
	hibernateClaim(t, m, sb)
	if err := m.SetEnv(t.Context(), sb.ID, kept, ""); err != nil {
		t.Errorf("repeat of the kept env on the hibernated claim: %v, want accepted", err)
	}
}

func TestAGuestEnvChangeNeedsARunningGuest(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"G": {Value: "1"}}})
	hibernateClaim(t, m, sb)
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "2"}}, ""); !errors.Is(err, ErrPaused) {
		t.Errorf("guest change while hibernated: %v, want ErrPaused", err)
	}
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "1"}, "H": {Value: "h", Guest: hostOnly}}, ""); err != nil {
		t.Errorf("host-only change while hibernated: %v, want accepted", err)
	}
	if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("Wake: %v", err)
	}
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "2"}}, ""); err != nil {
		t.Fatalf("guest change after wake: %v", err)
	}
	if got := eng.guestEnvs[lockedVsock(m, sb)]; got != "G=\"2\"\n" {
		t.Errorf("guest file %q, want G=2", got)
	}
	delete(eng.guestEnvs, lockedVsock(m, sb))
	if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "2"}}, ""); err != nil {
		t.Fatalf("repeated set: %v", err)
	}
	if got := eng.guestEnvs[lockedVsock(m, sb)]; got != "G=\"2\"\n" {
		t.Errorf("a repeated set left the guest file %q, want it rewritten", got)
	}
}

func TestAResendOfAnEnvTheGuestMissedIsRefusedWhileItCannotBeDelivered(t *testing.T) {
	for _, tt := range []struct {
		name          string
		pause, resume func(t *testing.T, m *Manager, sb *types.Sandbox)
	}{
		{"hibernated", hibernateClaim, wakeForTest},
		{
			"transition held",
			func(_ *testing.T, _ *Manager, sb *types.Sandbox) { sb.Transition.Lock() },
			func(_ *testing.T, _ *Manager, sb *types.Sandbox) { sb.Transition.Unlock() },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := envManager(t, eng, t.TempDir())
			sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"G": {Value: "1"}}})
			writeErr := errors.New("guest write failed")
			eng.guestEnvErr = writeErr
			if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "2"}}, ""); !errors.Is(err, writeErr) {
				t.Fatalf("set with a failed guest write: %v, want %v", err, writeErr)
			}
			eng.guestEnvErr = nil
			env := types.Env{"G": {Value: "2"}, "H": {Value: "h", Guest: hostOnly}}
			put := func() error { return m.SetEnv(t.Context(), sb.ID, env, "") }

			tt.pause(t, m, sb)
			if err := m.SetEnv(t.Context(), sb.ID, types.Env{"G": {Value: "2"}}, ""); !errors.Is(err, ErrPaused) {
				t.Errorf("resend while the guest file is behind: %v, want ErrPaused", err)
			}
			if err := put(); err != nil {
				t.Errorf("host-only change while the guest file is behind: %v, want accepted", err)
			}
			if err := put(); !errors.Is(err, ErrPaused) {
				t.Errorf("resend after the host-only change: %v, want ErrPaused", err)
			}
			tt.resume(t, m, sb)
			if err := put(); err != nil {
				t.Fatalf("resend to the running guest: %v", err)
			}
			if got := eng.guestEnvs[lockedVsock(m, sb)]; got != "G=\"2\"\n" {
				t.Errorf("guest file %q, want G=2", got)
			}
			tt.pause(t, m, sb)
			if err := put(); err != nil {
				t.Errorf("repeat of a delivered env: %v, want accepted", err)
			}
			tt.resume(t, m, sb)
		})
	}
}

func TestAnEnvRequestStoresWritesAndAnswersByClaimRequestAndGuestFile(t *testing.T) {
	const behind, current = "G=\"1\"\n", "G=\"2\"\n"
	stored, hostChange, guestChange := envPair("2", "1"), envPair("2", "2"), envPair("3", "1")
	writeErr := errors.New("guest write failed")
	for _, tt := range []struct {
		name   string
		paused bool
		mark   bool
		req    types.Env
		want   error
		env    types.Env
		file   string
		marked bool
	}{
		{"running, unchanged", false, false, stored, nil, stored, current, false},
		{"running, unchanged, file behind", false, true, stored, nil, stored, current, false},
		{"running, unchanged, guest write fails", false, false, stored, writeErr, stored, current, true},
		{"running, host-only change", false, false, hostChange, nil, hostChange, current, false},
		{"running, host-only change, file behind", false, true, hostChange, nil, hostChange, current, false},
		{"running, guest change", false, false, guestChange, nil, guestChange, "G=\"3\"\n", false},
		{"running, guest change, file behind", false, true, guestChange, nil, guestChange, "G=\"3\"\n", false},
		{"paused, unchanged", true, false, stored, nil, stored, current, false},
		{"paused, unchanged, file behind", true, true, stored, ErrPaused, stored, behind, true},
		{"paused, host-only change", true, false, hostChange, nil, hostChange, current, false},
		{"paused, host-only change, file behind", true, true, hostChange, nil, hostChange, behind, true},
		{"paused, guest change", true, false, guestChange, ErrPaused, stored, current, false},
		{"paused, guest change, file behind", true, true, guestChange, ErrPaused, stored, behind, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := envManager(t, eng, t.TempDir())
			sb := guestFileClaim(t, m, eng, tt.mark)
			if tt.paused {
				hibernateClaim(t, m, sb)
			}
			if errors.Is(tt.want, writeErr) {
				eng.edit(func() { eng.guestEnvErr = writeErr })
			}
			if err := m.SetEnv(t.Context(), sb.ID, tt.req, ""); !errors.Is(err, tt.want) {
				t.Fatalf("request: %v, want %v", err, tt.want)
			}
			m.mu.Lock()
			env, marked := sb.Env, sb.GuestEnvStale
			m.mu.Unlock()
			if !env.Equal(tt.env) || marked != tt.marked {
				t.Errorf("stored env %v, file marked behind: %t, want %v and %t", env, marked, tt.env, tt.marked)
			}
			if got := eng.guestEnvs[lockedVsock(m, sb)]; got != tt.file {
				t.Errorf("guest file %q, want %q", got, tt.file)
			}
			if !tt.paused {
				hibernateClaim(t, m, sb)
			}
			var refused error
			if tt.marked {
				refused = ErrPaused
			}
			if err := m.SetEnv(t.Context(), sb.ID, tt.env, ""); !errors.Is(err, refused) {
				t.Errorf("repeat on the hibernated claim: %v, want %v", err, refused)
			}
		})
	}
}

func TestAnEnvChangeWhoseJournalWriteFailsKeepsTheMarkOfAnEarlierGuestWrite(t *testing.T) {
	for name, req := range map[string]types.Env{"host-only change": envPair("2", "2"), "guest change": envPair("3", "1")} {
		t.Run(name, func(t *testing.T) {
			eng := newFakeEngine()
			m := envManager(t, eng, t.TempDir())
			sb := guestFileClaim(t, m, eng, true)
			breakStore(t, m)
			if err := m.SetEnv(t.Context(), sb.ID, req, ""); err == nil {
				t.Fatal("the change succeeded with an unwritable journal")
			}
			healStore(t, m)
			hibernateClaim(t, m, sb)
			if err := m.SetEnv(t.Context(), sb.ID, envPair("2", "1"), ""); !errors.Is(err, ErrPaused) {
				t.Errorf("resend to the hibernated claim: %v, want ErrPaused", err)
			}
		})
	}
}

func TestAHostOnlyChangeWhoseJournalWriteFailsLeavesTheMarkAGuestWriteCleared(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	sb := guestFileClaim(t, m, eng, true)
	eng.mu.Lock()
	resent := goErr(func() error { return m.SetEnv(t.Context(), sb.ID, envPair("2", "1"), "") })
	waitLockWaiter(t, "pool.(*fakeEngine).WriteGuestEnv")
	breakStore(t, m)
	m.store.writeMu.Lock()
	changed := goErr(func() error { return m.SetEnv(t.Context(), sb.ID, envPair("2", "2"), "") })
	waitFor(t, func() bool { return !m.store.synced() })
	eng.mu.Unlock()
	if err := <-resent; err != nil {
		t.Fatalf("the resend to the running guest: %v", err)
	}
	m.store.writeMu.Unlock()
	if err := <-changed; err == nil {
		t.Fatal("the host-only change succeeded with an unwritable journal")
	}
	healStore(t, m)
	hibernateClaim(t, m, sb)
	if err := m.SetEnv(t.Context(), sb.ID, envPair("2", "1"), ""); err != nil {
		t.Errorf("repeat on the hibernated claim after the guest write succeeded: %v", err)
	}
}

func TestAnIdenticalEnvPUTBesideAGuestWriteInFlightIsRefused(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	sb := guestFileClaim(t, m, eng, false)
	eng.mu.Lock()
	first := goErr(func() error { return m.SetEnv(t.Context(), sb.ID, envPair("3", "1"), "") })
	waitLockWaiter(t, "pool.(*fakeEngine).WriteGuestEnv")
	if err := m.SetEnv(t.Context(), sb.ID, envPair("3", "1"), ""); !errors.Is(err, ErrPaused) {
		t.Errorf("identical PUT while the first one writes the guest: %v, want ErrPaused", err)
	}
	eng.mu.Unlock()
	if err := <-first; err != nil {
		t.Fatalf("the first PUT: %v", err)
	}
}

func TestABootWritesAGuestFileThatIsBehind(t *testing.T) {
	coldBoot := func(t *testing.T, m *Manager, eng *fakeEngine, sb *types.Sandbox) {
		killVMM(eng, sb.VMName)
		runLiveness(t, m)
	}
	resize := func(t *testing.T, m *Manager, _ *fakeEngine, sb *types.Sandbox) {
		hibernateClaim(t, m, sb)
		mustResize(t, m, sb.ID, types.SizeXLarge)
	}
	started, changed := types.Env{"G": {Value: "1"}}, types.Env{"G": {Value: "2"}}
	for _, tt := range []struct {
		name  string
		env   types.Env
		boot  func(t *testing.T, m *Manager, eng *fakeEngine, sb *types.Sandbox)
		fails bool
		file  string
		want  error
	}{
		{"cold boot, changed entry", changed, coldBoot, false, "G=\"2\"\n", nil},
		{"cold boot, removed entry", nil, coldBoot, false, "", nil},
		{"guest reboot, changed entry", changed, rebootGuest, false, "G=\"2\"\n", nil},
		{"guest reboot, removed entry", nil, rebootGuest, false, "", nil},
		{"resize, removed entry", nil, resize, false, "", nil},
		{"guest reboot that fails to write an unchanged env", started, rebootGuest, true, "G=\"1\"\n", ErrPaused},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := envManager(t, eng, t.TempDir(), config.PoolSpec{PoolKey: testKey}, config.PoolSpec{PoolKey: xlargeKey})
			sb := mustProvision(t, m, testKey, ClaimOptions{Env: started})
			writeErr := errors.New("guest write failed")
			eng.edit(func() { eng.guestEnvErr = writeErr })
			if !tt.env.Equal(started) {
				if err := m.SetEnv(t.Context(), sb.ID, tt.env, ""); !errors.Is(err, writeErr) {
					t.Fatalf("set with a failed guest write: %v, want %v", err, writeErr)
				}
			}
			if !tt.fails {
				eng.edit(func() { eng.guestEnvErr = nil })
			}
			tt.boot(t, m, eng, sb)
			eng.edit(func() { eng.guestEnvErr = nil })
			cur, _ := m.byID(sb.ID)
			if got, wrote := eng.guestEnvs[lockedVsock(m, cur)]; !wrote || got != tt.file {
				t.Errorf("guest file %q after the boot, written: %v, want %q", got, wrote, tt.file)
			}
			hibernateClaim(t, m, cur)
			if err := m.SetEnv(t.Context(), sb.ID, tt.env, ""); !errors.Is(err, tt.want) {
				t.Errorf("resend to the hibernated claim after the boot: %v, want %v", err, tt.want)
			}
		})
	}
}

func TestAGuestEnvChangeOnAFailedClaimIsRefused(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	sb := guestFileClaim(t, m, eng, true)
	sb.Transition.Lock()
	m.failLocked(t.Context(), sb, "vmm exited")
	sb.Transition.Unlock()
	for name, req := range map[string]types.Env{"guest change": envPair("3", "1"), "unchanged request with the guest file behind": envPair("2", "1")} {
		if err := m.SetEnv(t.Context(), sb.ID, req, ""); !errors.Is(err, ErrFailed) {
			t.Errorf("%s on a failed claim: %v, want ErrFailed", name, err)
		}
	}
	if got := sb.Env["G"].Value; got != "2" {
		t.Errorf("refused change stored G=%q, want 2", got)
	}
}

func TestAFailedEnvDeliveryDestroysTheClaim(t *testing.T) {
	eng := newFakeEngine()
	eng.guestEnvErr = errors.New("guest write failed")
	m := envManager(t, eng, t.TempDir())
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Env: types.Env{"G": {Value: "1"}}}); err == nil {
		t.Fatal("claim succeeded with an undeliverable env")
	}
	if len(eng.removes) != 1 {
		t.Errorf("removed %v, want the claim's VM", eng.removes)
	}
	claimed := claimedCount(m)
	if claimed != 0 {
		t.Errorf("%d claims recorded, want none", claimed)
	}
}

func TestPatchEnvMergesAndRepairsTheGuest(t *testing.T) {
	eng := newFakeEngine()
	m := envManager(t, eng, t.TempDir())
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"GW": {Value: "Bearer k", Guest: hostOnly}, "MODE": {Value: "a"}}})
	sock := lockedVsock(m, sb)
	stored := func() types.Env {
		m.mu.Lock()
		defer m.mu.Unlock()
		return maps.Clone(sb.Env)
	}
	patch := func(p types.EnvPatch) error { return m.PatchEnv(t.Context(), sb.ID, p, "") }

	delete(eng.guestEnvs, sock)
	if err := patch(types.EnvPatch{"GW": {Value: "Bearer k2", Guest: hostOnly}}); err != nil {
		t.Fatalf("host-only patch: %v", err)
	}
	if got, wrote := eng.guestEnvs[sock]; wrote {
		t.Errorf("a host-only patch wrote the guest file %q", got)
	}
	if env := stored(); env["GW"].Value != "Bearer k2" || env["MODE"].Value != "a" {
		t.Errorf("env after the host-only patch = %v", env)
	}
	if err := patch(types.EnvPatch{"META": {Value: "x"}}); err != nil {
		t.Fatalf("guest patch: %v", err)
	}
	if got := eng.guestEnvs[sock]; got != "META=\"x\"\nMODE=\"a\"\n" {
		t.Errorf("guest file after adding META = %q", got)
	}
	if stored()["GW"].Value != "Bearer k2" {
		t.Error("a guest patch dropped the host-only value")
	}

	delete(eng.guestEnvs, sock)
	seq := m.store.mark().seq
	if err := patch(types.EnvPatch{"GW": {Value: "Bearer k2", Guest: hostOnly}, "ABSENT": nil}); err != nil {
		t.Fatalf("no-op patch: %v", err)
	}
	if got := eng.guestEnvs[sock]; got != "META=\"x\"\nMODE=\"a\"\n" || m.store.mark().seq != seq {
		t.Errorf("a no-op patch left guest env %q and journal seq %d, want repaired env and seq %d", got, m.store.mark().seq, seq)
	}
	delete(eng.guestEnvs, sock)
	if err := patch(types.EnvPatch{"META": {Value: "x"}}); err != nil {
		t.Fatalf("resent guest patch: %v", err)
	}
	if got := eng.guestEnvs[sock]; got != "META=\"x\"\nMODE=\"a\"\n" || m.store.mark().seq != seq {
		t.Errorf("a resent guest patch left the guest file %q and moved the journal to seq %d, want it rewritten and the journal untouched", got, m.store.mark().seq)
	}
	if err := patch(types.EnvPatch{"MODE": nil, "META": nil}); err != nil {
		t.Fatalf("removing patch: %v", err)
	}
	if got, wrote := eng.guestEnvs[sock]; !wrote || got != "" {
		t.Errorf("guest file after removing every guest entry = %q (written %t), want emptied", got, wrote)
	}
	if env := stored(); len(env) != 1 || env["GW"].Value != "Bearer k2" {
		t.Errorf("env after removals = %v, want only the host-only entry", env)
	}

	big, drop := types.EnvPatch{}, types.EnvPatch{}
	for i := range 7 {
		big[fmt.Sprintf("BIG_%d", i)] = &types.EnvVar{Value: strings.Repeat("v", 8190), Guest: hostOnly}
		drop[fmt.Sprintf("BIG_%d", i)] = nil
	}
	if err := patch(big); err != nil {
		t.Fatalf("a patch under the total cap: %v", err)
	}
	last := types.EnvPatch{"BIG_7": {Value: strings.Repeat("v", 8190), Guest: hostOnly}}
	if err := last.Validate(); err != nil {
		t.Fatalf("the last entry alone: %v", err)
	}
	if err := patch(last); !errors.Is(err, ErrBadEnv) || strings.Contains(err.Error(), "vvvv") {
		t.Errorf("a patch that takes the merged env past the cap: %v, want ErrBadEnv without the value", err)
	}
	if err := patch(drop); err != nil || len(stored()) != 1 {
		t.Fatalf("dropping the big entries: %v, env %d entries", err, len(stored()))
	}
	if err := m.PatchEnv(t.Context(), sb.ID, types.EnvPatch{"X": nil}, "acme"); !errors.Is(err, ErrUnknownSandbox) {
		t.Errorf("another tenant's patch: %v, want ErrUnknownSandbox", err)
	}

	hibernateClaim(t, m, sb)
	if err := patch(types.EnvPatch{"MODE": {Value: "b"}}); !errors.Is(err, ErrPaused) {
		t.Errorf("guest patch while hibernated: %v, want ErrPaused", err)
	}
	if err := patch(types.EnvPatch{"GW": {Value: "Bearer k3", Guest: hostOnly}}); err != nil || stored()["GW"].Value != "Bearer k3" {
		t.Errorf("host-only patch while hibernated: %v, env %v", err, stored())
	}
}

func TestAnInjectNeedsAHostThePoolIntercepts(t *testing.T) {
	pol := &egress.Policy{Allow: []egress.Rule{{Host: "api.github.com", Secret: "gh", Intercept: egress.InterceptAlways}, {Host: "*.corp.test", Intercept: egress.InterceptAlways}, {Host: "plain.test"}}}
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: pol})
	sb := mustClaim(t, m, testKey)
	for name, patch := range map[string]types.EnvPatch{
		"a plain host":             injectPatch("X-Api-Key", "plain.test"),
		"an unlisted host":         injectPatch("X-Api-Key", "other.test"),
		"the pool secret's header": injectPatch("authorization", "api.github.com"),
		"a transport header":       injectPatch("Content-Length", "git.corp.test"),
	} {
		if err := m.PatchEnv(t.Context(), sb.ID, patch, ""); !errors.Is(err, ErrBadEnv) {
			t.Errorf("%s: %v, want ErrBadEnv", name, err)
		}
	}
	if env, _ := m.Env(sb.ID, ""); env != nil {
		t.Errorf("a refused inject left env %v", env)
	}
	if err := m.PatchEnv(t.Context(), sb.ID, injectPatch("X-Api-Key", "api.github.com", "*.corp.test"), ""); err != nil {
		t.Fatalf("an intercepted inject: %v", err)
	}
	if got := credentialsFor(sb, "git.corp.test"); got != "KEY:X-Api-Key=k" {
		t.Errorf("credentials for git.corp.test %q, want KEY:X-Api-Key=k", got)
	}
}

func TestAnInjectNeedsTheTenantClassToAllowTheHost(t *testing.T) {
	pol := &egress.Policy{Allow: []egress.Rule{{Host: "api.github.com", Intercept: egress.InterceptAlways}, {Host: "*.corp.test", Intercept: egress.InterceptAlways}}}
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: pol})
	editEgress(t, m, func(cfg *config.Config) {
		cfg.EgressClasses = []config.EgressClass{{Name: "desk", Egress: &egress.Policy{Allow: []egress.Rule{{Host: "*.corp.test"}}}}}
	})
	sb := mustProvision(t, m, testKey, ClaimOptions{Tenant: "acme", EgressClass: "desk"})
	if err := m.PatchEnv(t.Context(), sb.ID, injectPatch("X-Api-Key", "api.github.com"), "acme"); !errors.Is(err, ErrBadEnv) {
		t.Errorf("a host the class denies: %v, want ErrBadEnv", err)
	}
	if err := m.PatchEnv(t.Context(), sb.ID, injectPatch("X-Api-Key", "git.corp.test"), "acme"); err != nil {
		t.Errorf("a host the pool intercepts and the class allows: %v", err)
	}
}

func TestAClaimWithAnUninterceptedInjectIsRefused(t *testing.T) {
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: interceptPolicy()})
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Env: injectEnv("k", "other.test")}); !errors.Is(err, ErrBadEnv) {
		t.Fatalf("claim: %v, want ErrBadEnv", err)
	}
	claimed := claimedCount(m)
	if claimed != 0 || len(eng.removedNames()) != 1 {
		t.Errorf("%d claims left and %v removed, want none kept and the VM destroyed", claimed, eng.removedNames())
	}
}

func TestAClaimOnAPoolWithoutEgressRefusesAnInjectOnlyItsTenantClassIntercepts(t *testing.T) {
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1})
	editEgress(t, m, func(cfg *config.Config) {
		cfg.EgressClasses = []config.EgressClass{{Name: "desk", Egress: interceptPolicy()}}
	})
	_, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Tenant: "acme", EgressClass: "desk", Env: injectEnv("k", "api.github.com")})
	if !errors.Is(err, ErrBadEnv) {
		t.Fatalf("claim: %v, want ErrBadEnv: a pooled claim never takes its class policy, so the inject could never apply", err)
	}
}

func TestEachClaimInjectsItsOwnCredentialAndAHostOnlyChangeNeedsNoGuest(t *testing.T) {
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: interceptPolicy()})
	claim := func(value string) *types.Sandbox {
		t.Helper()
		sb := mustProvision(t, m, testKey, ClaimOptions{Env: injectEnv(value, "api.github.com")})
		return sb
	}
	a, b, plain := claim("a"), claim("b"), mustClaim(t, m, testKey)
	if got := credentialsFor(a, "api.github.com") + "|" + credentialsFor(b, "api.github.com") + "|" + credentialsFor(plain, "api.github.com"); got != "KEY:X-Api-Key=a|KEY:X-Api-Key=b|" {
		t.Errorf("credentials %q, want each claim's own and none for the plain claim", got)
	}
	m.mu.Lock()
	a.HibernateSnap = "snap"
	m.mu.Unlock()
	if err := m.PatchEnv(t.Context(), a.ID, types.EnvPatch{"KEY": {Value: "a2", Guest: hostOnly, Inject: &types.EnvInject{Hosts: []string{"api.github.com"}, Header: "X-Api-Key"}}}, ""); err != nil {
		t.Fatalf("rotate on a hibernated claim: %v", err)
	}
	if got, wrote := eng.guestEnvs[a.VsockSocket]; wrote || credentialsFor(a, "api.github.com") != "KEY:X-Api-Key=a2" {
		t.Errorf("guest file %q (written %v), credentials %q; want no guest write and the rotated value", got, wrote, credentialsFor(a, "api.github.com"))
	}
	if err := m.SetEnv(t.Context(), b.ID, types.Env{}, ""); err != nil || credentialsFor(b, "api.github.com") != "" {
		t.Errorf("clear: %v, credentials %q; want none", err, credentialsFor(b, "api.github.com"))
	}
}

func TestInjectsSurviveARestartAndAReloadThatDropsTheInterceptStopsThem(t *testing.T) {
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	dataDir := t.TempDir()
	spec := config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: &egress.Policy{Allow: []egress.Rule{{Host: "api.github.com", Intercept: egress.InterceptAlways}}}}
	m := egressManagerAt(t, eng, dataDir, spec)
	env := injectEnv("k", "api.github.com")
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: env})
	m2 := egressManagerAt(t, eng, dataDir, spec)
	if err := m2.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	restored, _ := m2.byID(sb.ID)
	if got := credentialsFor(restored, "api.github.com"); got != "KEY:X-Api-Key=k" {
		t.Errorf("credentials after a restart %q, want the persisted inject", got)
	}
	editEgress(t, m2, func(cfg *config.Config) {
		cfg.Pools = []config.PoolSpec{{PoolKey: testKey, Warm: 1, Egress: &egress.Policy{Allow: []egress.Rule{{Host: "api.github.com"}}}}}
	})
	v := m2.view.Load()
	if gap := v.out.InjectGap(restored, env); len(gap) != 1 {
		t.Errorf("gap after the intercept rule went %v, want the inject named", gap)
	}
}

func TestAnInjectShapeRidesTheEnvWriteIntoTheCredential(t *testing.T) {
	for _, tt := range []struct {
		name   string
		policy *egress.Policy
		host   string
		inject types.EnvInject
	}{
		{"header with a placeholder", interceptPolicy(), "api.github.com", types.EnvInject{Header: "X-Api-Key", Placeholder: "@KEY@"}},
		{"query with body on an inject rule", &egress.Policy{Allow: []egress.Rule{{Host: "*", Intercept: egress.InterceptInject}}}, "graph.example.com", types.EnvInject{Query: "access_token", Body: true, Placeholder: "@FB@"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			eng.sockRoot = outboundtest.SockRoot(t)
			m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: tt.policy})
			sb := mustClaim(t, m, testKey)
			inject := tt.inject
			inject.Hosts = []string{tt.host}
			if err := m.PatchEnv(t.Context(), sb.ID, types.EnvPatch{"KEY": {Value: "k", Guest: hostOnly, Inject: &inject}}, ""); err != nil {
				t.Fatalf("patch: %v", err)
			}
			var names []string
			for name, v := range sb.Injections(tt.host) {
				names = append(names, name)
				if in := v.Inject; v.Value != "k" || in.Header != inject.Header || in.Query != inject.Query || in.Body != inject.Body || in.Placeholder != inject.Placeholder {
					t.Errorf("%s injects %q with %+v, want k with %+v", name, v.Value, *in, inject)
				}
			}
			if !slices.Equal(names, []string{"KEY"}) {
				t.Errorf("injections into %s %v, want KEY", tt.host, names)
			}
		})
	}
}

func TestALostInterceptRefusesOnlyAChangedInject(t *testing.T) {
	eng := newFakeEngine()
	eng.sockRoot = outboundtest.SockRoot(t)
	m := egressManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Egress: interceptPolicy()})
	sb := mustClaim(t, m, testKey)
	if err := m.PatchEnv(t.Context(), sb.ID, injectPatch("X-Api-Key", "api.github.com"), ""); err != nil {
		t.Fatalf("inject: %v", err)
	}
	editEgress(t, m, func(cfg *config.Config) {
		cfg.Pools = []config.PoolSpec{{PoolKey: testKey, Warm: 1, Egress: &egress.Policy{Allow: []egress.Rule{{Host: "api.github.com"}}}}}
	})
	if err := m.PatchEnv(t.Context(), sb.ID, types.EnvPatch{"OTHER": {Value: "o", Guest: hostOnly}}, ""); err != nil {
		t.Errorf("an unrelated patch after the intercept went: %v", err)
	}
	if err := m.PatchEnv(t.Context(), sb.ID, injectPatch("X-Other", "api.github.com"), ""); !errors.Is(err, ErrBadEnv) {
		t.Errorf("a changed inject after the intercept went: %v, want ErrBadEnv", err)
	}
}

func TestHostEnvMemoryOnlyKeepsValuesOffDiskAndARestartReportsThemMissing(t *testing.T) {
	for _, memoryOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("memory_only=%v", memoryOnly), func(t *testing.T) {
			eng := newFakeEngine()
			dataDir := t.TempDir()
			cfg := &config.Config{DataDir: dataDir, APIToken: "root", HostEnvMemoryOnly: memoryOnly}
			m := envManagerOf(t, eng, cfg)
			sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"gw": {Value: "Bearer a", Guest: hostOnly}, "SEEN": {Value: "yes"}}})
			if v, _ := sb.HiddenEnv("gw"); v != "Bearer a" {
				t.Errorf("running claim holds %q, want the value in memory", v)
			}
			claims, err := newClaimStore(dataDir, false).load()
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if gw := claims[sb.ID].Env["gw"]; (gw.Value == "") != memoryOnly || gw.Missing != memoryOnly || claims[sb.ID].Env["SEEN"].Value != "yes" {
				t.Errorf("journal gw %+v, want the value kept only without memory_only", gw)
			}

			m2 := envManagerOf(t, eng, cfg)
			if err = m2.Reconcile(t.Context()); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			summary, _ := m2.Sandbox(sb.ID)
			listed := m2.Sandboxes("", "", nil, "", 0)
			read, err := m2.Env(sb.ID, "")
			if err != nil || summary.EnvMissing != memoryOnly || len(listed) != 1 || listed[0].EnvMissing != memoryOnly || read["gw"].Missing != memoryOnly {
				t.Errorf("after a restart: summary %v, list %+v, read %+v %v; want missing reported only with memory_only", summary.EnvMissing, listed, read, err)
			}
			if err = m2.PatchEnv(t.Context(), sb.ID, types.EnvPatch{"gw": {Value: "Bearer b", Guest: hostOnly}}, ""); err != nil {
				t.Fatalf("re-push: %v", err)
			}
			restored, _ := m2.byID(sb.ID)
			summary, _ = m2.Sandbox(sb.ID)
			if v, _ := restored.HiddenEnv("gw"); v != "Bearer b" || summary.EnvMissing {
				t.Errorf("after a re-push: %q, env_missing %v; want the value back and the flag clear", v, summary.EnvMissing)
			}
		})
	}
}

func TestTurningHostEnvMemoryOnlyOnDropsTheValuesAJournalStillHolds(t *testing.T) {
	eng := newFakeEngine()
	dataDir := t.TempDir()
	m := envManagerOf(t, eng, &config.Config{DataDir: dataDir, APIToken: "root"})
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"gw": {Value: "Bearer a", Guest: hostOnly}}})
	m2 := envManagerOf(t, eng, &config.Config{DataDir: dataDir, APIToken: "root", HostEnvMemoryOnly: true})
	if err := m2.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	restored, _ := m2.byID(sb.ID)
	claims, err := newClaimStore(dataDir, false).load()
	if v, _ := restored.HiddenEnv("gw"); v != "" || err != nil || claims[sb.ID].Env["gw"].Value != "" {
		t.Errorf("after the first memory-only boot: held %q, journal %+v %v; want the value gone from both", v, claims[sb.ID].Env, err)
	}
}

func TestHostEnvMemoryOnlyDropsValuesWhenAClaimHibernates(t *testing.T) {
	for _, memoryOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("memory_only=%v", memoryOnly), func(t *testing.T) {
			cfg := &config.Config{DataDir: t.TempDir(), APIToken: "root", HostEnvMemoryOnly: memoryOnly}
			m := envManagerOf(t, newFakeEngine(), cfg)
			sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"gw": {Value: "Bearer a", Guest: hostOnly}}})
			hibernateClaim(t, m, sb)
			v, _ := sb.HiddenEnv("gw")
			held := v != ""
			summary, _ := m.Sandbox(sb.ID)
			if held == memoryOnly || summary.EnvMissing != memoryOnly {
				t.Errorf("hibernated claim holds the value %v, env_missing %v; want it dropped only with memory_only", held, summary.EnvMissing)
			}
		})
	}
}

func TestHostEnvMemoryOnlyDropsValuesWhenAnUnconfirmedHibernateIsAdopted(t *testing.T) {
	eng := newFakeEngine()
	m := envManagerOf(t, eng, &config.Config{DataDir: t.TempDir(), APIToken: "root", HostEnvMemoryOnly: true})
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: types.Env{"gw": {Value: "Bearer a", Guest: hostOnly}}})
	leaveDanglingIntent(t, m, eng, sb)
	eng.edit(func() { eng.snapListErr = nil })
	hibernateClaim(t, m, sb)
	m.mu.Lock()
	snap := sb.HibernateSnap
	m.mu.Unlock()
	if v, _ := sb.HiddenEnv("gw"); v != "" || snap == "" {
		t.Errorf("adopted hibernate %q still holds %q, want it dropped", snap, v)
	}
}

func injectEnv(value string, hosts ...string) types.Env {
	return types.Env{"KEY": {Value: value, Guest: hostOnly, Inject: &types.EnvInject{Hosts: hosts, Header: "X-Api-Key"}}}
}

func injectPatch(header string, hosts ...string) types.EnvPatch {
	return types.EnvPatch{"KEY": {Value: "k", Guest: hostOnly, Inject: &types.EnvInject{Hosts: hosts, Header: header}}}
}

func credentialsFor(sb *types.Sandbox, host string) string {
	var out []string
	for name, v := range sb.Injections(host) {
		out = append(out, name+":"+v.Inject.Header+"="+v.Value)
	}
	return strings.Join(out, ",")
}

func envManager(t *testing.T, eng *fakeEngine, dataDir string, pools ...config.PoolSpec) *Manager {
	t.Helper()
	return envManagerOf(t, eng, &config.Config{DataDir: dataDir, APIToken: "root", Pools: pools})
}

func envManagerOf(t *testing.T, eng *fakeEngine, cfg *config.Config) *Manager {
	t.Helper()
	t.Setenv("GH_TOKEN", "node-gh")
	secrets := testSecrets(t,
		egress.SecretSpec{Name: "gh", Header: "Authorization", ValueEnv: "GH_TOKEN"},
		egress.SecretSpec{Name: "gw", Header: "Authorization"},
	)
	m, err := newManager(t, cfg, eng, secrets, testBackends(t, cfg))
	if err != nil {
		t.Fatalf("manager: %v", err)
	}
	putTenants(t, m, tenants.TenantSpec{Name: "acme", Token: "acme-tok"})
	return m
}

func envPair(guest, host string) types.Env {
	return types.Env{"G": {Value: guest}, "H": {Value: host, Guest: hostOnly}}
}

func guestFileClaim(t *testing.T, m *Manager, eng *fakeEngine, behind bool) *types.Sandbox {
	t.Helper()
	sb := mustProvision(t, m, testKey, ClaimOptions{Env: envPair("1", "1")})
	var want error
	if behind {
		want = errors.New("guest write failed")
	}
	eng.edit(func() { eng.guestEnvErr = want })
	if err := m.SetEnv(t.Context(), sb.ID, envPair("2", "1"), ""); !errors.Is(err, want) {
		t.Fatalf("set env: %v, want %v", err, want)
	}
	eng.edit(func() { eng.guestEnvErr = nil })
	return sb
}

func rebootGuest(t *testing.T, m *Manager, _ *fakeEngine, sb *types.Sandbox) {
	t.Helper()
	m.Rebooted(t.Context(), sb, "boot-2")
	waitJournaledReboot(t, m, sb.ID, 1, "boot-2")
}

func lockedVsock(m *Manager, sb *types.Sandbox) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sb.VsockSocket
}

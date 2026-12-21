package pool

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/egress"
	"github.com/cocoonstack/sandbox/sandboxd/engine"
	"github.com/cocoonstack/sandbox/sandboxd/outbound"
	"github.com/cocoonstack/sandbox/sandboxd/outbound/outboundtest"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestIdleOnceHibernatesPastThreshold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
		sb := mustClaim(t, m, testKey)

		sweepIdle(t, m)
		if hibernated(m) != 0 {
			t.Fatal("fresh claim hibernated before its threshold")
		}

		backdate(m, sb, 2*time.Second)
		sweepIdle(t, m)
		if hibernated(m) != 1 {
			t.Fatal("idle claim was not hibernated")
		}

		sweepIdle(t, m)
		if hibernated(m) != 1 {
			t.Error("second sweep disturbed the hibernated claim")
		}
	})
}

func TestIdleHibernateDefaultAppliesOnlyToUnpooledKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1})
		editView(m, func(v *configView) { v.idleDefault = time.Second })

		sb := mustClaim(t, m, testKey)
		backdate(m, sb, time.Hour)
		sweepIdle(t, m)
		if hibernated(m) != 0 {
			t.Fatal("pooled key without the policy was idle-hibernated by the node default")
		}

		unpooled := tplKey("tpl:v1")
		sb2 := mustProvision(t, m, unpooled, ClaimOptions{TTL: time.Hour})
		backdate(m, sb2, time.Hour)
		sweepIdle(t, m)
		if hibernated(m) != 1 {
			t.Fatal("idle claim was not hibernated")
		}
	})
}

func TestActivityStampsBlockIdleSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
		sb := mustClaim(t, m, testKey)
		backdate(m, sb, 2*time.Second)

		_, _, done, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token})
		if err != nil {
			t.Fatalf("WakeAgentSocket: %v", err)
		}
		done()
		sweepIdle(t, m)
		if hibernated(m) != 0 {
			t.Fatal("active claim hibernated despite a fresh data-plane stamp")
		}
	})
}

func TestRenewKeepsAnIdleClaimIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
		sb := mustClaim(t, m, testKey)
		backdate(m, sb, 2*time.Second)

		if _, err := m.Renew(t.Context(), sb.ID, Cred{Token: sb.Token}, time.Hour, ""); err != nil {
			t.Fatalf("Renew: %v", err)
		}
		sweepIdle(t, m)
		if hibernated(m) != 1 {
			t.Fatal("a renewed claim with no data-plane activity was not hibernated")
		}
	})
}

func TestHeldConnectionBlocksIdleSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
		sb := mustClaim(t, m, testKey)
		_, _, done, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token})
		if err != nil {
			t.Fatalf("WakeAgentSocket: %v", err)
		}

		backdate(m, sb, time.Hour)
		sweepIdle(t, m)
		if hibernated(m) != 0 {
			t.Fatal("claim with an open connection was idle-hibernated")
		}

		done()
		sweepIdle(t, m)
		if hibernated(m) != 0 {
			t.Fatal("idle clock did not restart when the connection closed")
		}

		backdate(m, sb, 2*time.Second)
		sweepIdle(t, m)
		if hibernated(m) != 1 {
			t.Fatal("idle claim was not hibernated")
		}
	})
}

func TestEgressRequestInFlightBlocksIdleSweep(t *testing.T) {
	release := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(origin.Close)
	releaseOrigin := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOrigin)
	pol := &egress.Policy{Allow: []egress.Rule{{Host: outboundtest.Hostname(t, origin.URL)}}}
	m := egressManager(t, newFakeEngine(), config.PoolSpec{PoolKey: testKey, IdleHibernateSeconds: 1, Egress: pol})
	withOutbound(t, m, func(o *outbound.Options) { o.Dial = (&net.Dialer{}).DialContext })
	sb := outboundtest.VsockSandbox(t, "sb_inflight", testKey)
	sb.VMName = "sbx-inflight-1"
	addClaim(m, sb)
	if armErr := m.out.ArmProxy(t.Context(), sb); armErr != nil {
		t.Fatalf("arm proxy: %v", armErr)
	}
	result := make(chan error, 1)
	go func() {
		resp, err := outboundtest.EgressClient(engine.DoorPath(sb.VsockSocket, engine.EgressPort)).Get(origin.URL + "/")
		if err == nil {
			resp.Body.Close()
		}
		result <- err
	}()
	waitFor(t, sb.Busy)
	backdate(m, sb, time.Hour)
	sweepIdle(t, m)
	if hibernated(m) != 0 {
		t.Fatal("claim with an egress request in flight was idle-hibernated")
	}

	releaseOrigin()
	if err := <-result; err != nil {
		t.Fatalf("request through the proxy: %v", err)
	}
	waitFor(t, func() bool { return !sb.Busy() })
	sweepIdle(t, m)
	if hibernated(m) != 0 {
		t.Fatal("idle clock did not restart when the egress request ended")
	}
	backdate(m, sb, time.Hour)
	sweepIdle(t, m)
	if hibernated(m) != 1 {
		t.Fatal("idle claim was not hibernated")
	}
}

func TestIdleSweepSkipsAClaimWhoseTransitionIsHeld(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
	sb := mustClaim(t, m, testKey)
	sb.Transition.Lock()
	t.Cleanup(sb.Transition.Unlock)
	m.mu.Lock()
	sb.PendingSnap = interruptedHib
	m.mu.Unlock()
	backdate(m, sb, time.Hour)

	sweepIdle(t, m)
	if n := eng.hibernateCount(); n != 0 {
		t.Errorf("the sweep hibernated a claim whose transition lock is held, %d engine hibernates", n)
	}
}

func TestIdleSweepSettlesTheCaptureAFailedSettleLeft(t *testing.T) {
	eng := newFakeEngine()
	eng.stopErr = errors.New("ops lock busy")
	m, sb := reconcileInterrupted(t, eng, interruptedHib, "", []string{interruptedHib})
	waitSettled(t, sb)
	eng.edit(func() { eng.stopErr = nil })
	editView(m, func(v *configView) { v.idleDefault = time.Second })
	backdate(m, sb, time.Hour)

	sweepIdle(t, m)
	m.mu.Lock()
	defer m.mu.Unlock()
	if sb.PendingSnap != "" || sb.HibernateSnap != interruptedHib {
		t.Errorf("intent %q hibernate snap %q, want the intent cleared and %q adopted", sb.PendingSnap, sb.HibernateSnap, interruptedHib)
	}
}

func TestIdleSweepBoundsTheSettleOfAStuckIntent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		eng.snapListErr = errors.New("cocoon unreachable")
		m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 2, IdleHibernateSeconds: 1})
		stuck := mustClaim(t, m, testKey)
		other := mustClaim(t, m, testKey)
		m.mu.Lock()
		stuck.PendingSnap = interruptedHib
		m.mu.Unlock()
		backdate(m, stuck, time.Hour)

		m.idleOnce(t.Context())
		time.Sleep(idleSettleTimeout + captureResumeRetry)
		synctest.Wait()
		if m.sweeps.idle.Load() {
			t.Fatalf("the sweep still runs %v after it started, want it bounded by %v", idleSettleTimeout+captureResumeRetry, idleSettleTimeout)
		}
		if stuck.PendingSnap != interruptedHib || stuck.Failed != "" || eng.hibernateCount() != 0 {
			t.Errorf("intent %q failed %q hibernates %d, want the intent kept, the claim not failed and nothing hibernated", stuck.PendingSnap, stuck.Failed, eng.hibernateCount())
		}

		stuck.Touch()
		backdate(m, other, time.Hour)
		sweepIdle(t, m)
		if eng.hibernateCount() != 1 || other.HibernateSnap == "" {
			t.Errorf("hibernates %d snap %q, want the next pass to hibernate the other idle claim", eng.hibernateCount(), other.HibernateSnap)
		}
	})
}

func TestIdleSweepRechecksActivityAfterTheSettleResumedTheGuest(t *testing.T) {
	for _, tt := range []struct {
		name       string
		replicated bool
		activity   func(m *Manager, sb *types.Sandbox)
	}{
		{"hold", false, func(_ *Manager, sb *types.Sandbox) { sb.Hold() }},
		{"stamp", false, func(_ *Manager, sb *types.Sandbox) { sb.Touch() }},
		{"fence", true, func(m *Manager, _ *types.Sandbox) { m.tripFence() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
			sb := mustClaim(t, m, testKey)
			m.mu.Lock()
			sb.Replicated = tt.replicated
			sb.PendingSnap = interruptedHib
			m.mu.Unlock()
			backdate(m, sb, time.Hour)
			eng.edit(func() { eng.startHook = func() { tt.activity(m, sb) } })

			sweepIdle(t, m)
			m.mu.Lock()
			defer m.mu.Unlock()
			if sb.PendingSnap != "" || sb.HibernateSnap != "" || eng.hibernateCount() != 0 || len(eng.starts) != 1 {
				t.Errorf("intent %q hibernate snap %q hibernates %d starts %d, want the intent settled, the guest resumed and no hibernate",
					sb.PendingSnap, sb.HibernateSnap, eng.hibernateCount(), len(eng.starts))
			}
			if sb.Busy() {
				sb.UnholdIdle()
			}
		})
	}
}

func TestIdleSweepLeavesAFencedReplicatedClaimsIntent(t *testing.T) {
	eng := newFakeEngine()
	eng.edit(func() { eng.snapshots = append(eng.snapshots, interruptedHib) })
	m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
	sb := mustClaim(t, m, testKey)
	m.mu.Lock()
	sb.Replicated = true
	sb.PendingSnap = interruptedHib
	m.mu.Unlock()
	backdate(m, sb, time.Hour)
	m.tripFence()

	sweepIdle(t, m)
	m.mu.Lock()
	intent, snap := sb.PendingSnap, sb.HibernateSnap
	m.mu.Unlock()
	if intent != interruptedHib || snap != "" || len(eng.stops) != 0 || len(eng.starts) != 0 || eng.hibernateCount() != 0 {
		t.Errorf("fenced: intent %q hibernate snap %q stops %q starts %q hibernates %d, want the intent untouched and no engine call",
			intent, snap, eng.stops, eng.starts, eng.hibernateCount())
	}
	if events := usageEventsOf(t, m, sb.ID); strings.Contains(events, "hibernate") {
		t.Errorf("fenced: usage events %q hold a hibernate", events)
	}

	m.liftFence()
	sweepIdle(t, m)
	m.mu.Lock()
	defer m.mu.Unlock()
	if sb.PendingSnap != "" || sb.HibernateSnap != interruptedHib {
		t.Errorf("unfenced: intent %q hibernate snap %q, want the intent cleared and %q adopted", sb.PendingSnap, sb.HibernateSnap, interruptedHib)
	}
	if events := usageEventsOf(t, m, sb.ID); !strings.Contains(events, "hibernate") {
		t.Errorf("unfenced: usage events %q hold no hibernate", events)
	}
}

func TestIdleSweepStopsAfterOneSettleWhenAReleaseLeavesTheIntent(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, IdleHibernateSeconds: 1})
	sb := mustClaim(t, m, testKey)
	m.mu.Lock()
	sb.SaveSnap = interruptedSave
	m.mu.Unlock()
	backdate(m, sb, time.Hour)
	eng.edit(func() {
		eng.captureHook = sync.OnceFunc(func() {
			if err := m.Release(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
				t.Errorf("release during the settle: %v", err)
			}
		})
	})

	sweepIdle(t, m)
	eng.mu.Lock()
	waits := len(eng.captureWaits)
	eng.mu.Unlock()
	if waits != 1 || eng.hibernateCount() != 0 {
		t.Errorf("settles %d hibernates %d, want one bounded settle and no hibernate", waits, eng.hibernateCount())
	}
}

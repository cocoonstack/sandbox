package pool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

const (
	heavy = 500
	light = 50
)

func TestAProvisionedClaimCreatesItsVMWithTheWeight(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*testing.T, *fakeEngine) (*Manager, types.PoolKey)
	}{
		{"cold boot", func(t *testing.T, eng *fakeEngine) (*Manager, types.PoolKey) {
			return newTestManager(t, eng), testKey
		}},
		{"golden clone", func(t *testing.T, eng *fakeEngine) (*Manager, types.PoolKey) {
			return newGoldenManager(t, eng, config.PoolSpec{PoolKey: testKey}), testKey
		}},
		{"promoted template", func(t *testing.T, eng *fakeEngine) (*Manager, types.PoolKey) {
			m := newTestManager(t, eng)
			key, _ := mustPromote(t, m, mustClaim(t, m, testKey), "app", "")
			return m, key
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m, key := tt.setup(t, eng)
			sb := mustProvision(t, m, key, ClaimOptions{CPUWeight: heavy})
			assertWeight(t, m, sb, heavy)
			if calls := eng.weightVerbs(); len(calls) != 0 {
				t.Errorf("vm cgroup calls %v, want the create flag alone", calls)
			}
		})
	}
}

func TestAWarmClaimSetsTheWeightAfterItsCommitAndOffItsLatency(t *testing.T) {
	eng, m, _ := warmedPool(t, 1)
	returned, journaledAtCall := make(chan struct{}), make(chan int, 1)
	eng.weightHook = func() {
		weight := 0
		for _, sb := range journaled(t, m) {
			weight = sb.CPUWeight
		}
		journaledAtCall <- weight
		select {
		case <-returned:
		case <-time.After(3 * time.Second):
			t.Error("the claim waited for vm cgroup")
		}
	}
	sb, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{CPUWeight: heavy})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	close(returned)
	select {
	case got := <-journaledAtCall:
		if got != heavy {
			t.Errorf("journaled weight %d when vm cgroup ran, want the committed %d", got, heavy)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a warm claim with a weight never ran vm cgroup")
	}
	waitFor(t, func() bool { return eng.weightOf(sb.VMName) == heavy })
	assertWeight(t, m, sb, heavy)
	if calls, want := eng.weightVerbs(), []string{sb.VMName + " 500"}; !slices.Equal(calls, want) {
		t.Errorf("vm cgroup calls %v, want %v", calls, want)
	}
}

func TestAClaimWithoutAWeightNeverAsksCocoonForOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng, m, _ := warmedPool(t, 1)
		eng.weightSupportErr = errors.New("asked for vm cgroup support")
		if _, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{}); err != nil {
			t.Fatalf("warm claim: %v", err)
		}
		cold := mustProvision(t, m, testKey, ClaimOptions{})
		runLiveness(t, m)
		runLiveness(t, m)
		hibernateClaim(t, m, cold)
		wakeForTest(t, m, cold)
		synctest.Wait()
		if calls := eng.weightVerbs(); len(calls) != 0 {
			t.Errorf("vm cgroup calls %v, want none", calls)
		}
		if got := eng.weightOf(cold.VMName); got != 0 {
			t.Errorf("provisioned with weight %d, want no flag", got)
		}
	})
}

func TestTheLivenessPassRetriesAWeightAWarmClaimsVMNeverTook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng, m, _ := warmedPool(t, 1)
		eng.weightErr = errors.New("cocoon vm cgroup: exit status 1")
		sb, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{CPUWeight: heavy})
		if err != nil {
			t.Fatalf("a failed vm cgroup failed the claim: %v", err)
		}
		synctest.Wait()
		if calls := eng.weightVerbs(); len(calls) != 1 || eng.weightOf(sb.VMName) != 0 {
			t.Fatalf("vm cgroup calls %v at weight %d, want one failed call", calls, eng.weightOf(sb.VMName))
		}
		eng.edit(func() { eng.weightErr = nil })
		runLiveness(t, m)
		assertWeight(t, m, sb, heavy)
		runLiveness(t, m)
		if calls := eng.weightVerbs(); len(calls) != 2 {
			t.Errorf("vm cgroup calls %v, want none once the list shows the weight", calls)
		}
	})
}

func TestTheLivenessPassLeavesAMissedWeightToTheWakeOfAHibernatedClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng, m, _ := warmedPool(t, 1)
		eng.weightErr = errors.New("cocoon vm cgroup: exit status 1")
		sb, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{CPUWeight: heavy})
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		synctest.Wait()
		eng.edit(func() { eng.weightErr = nil })
		hibernateClaim(t, m, sb)
		runLiveness(t, m)
		if calls := eng.weightVerbs(); len(calls) != 1 {
			t.Errorf("vm cgroup calls %v, want none for the hibernated claim", calls)
		}
		wakeForTest(t, m, sb)
		runLiveness(t, m)
		assertWeight(t, m, sb, heavy)
	})
}

func TestAClaimRecordWithoutAWeightReloadsAtTheDefaultAndNeverAsksCocoon(t *testing.T) {
	eng, dir := newFakeEngine(), t.TempDir()
	sb := mustClaim(t, newTestManagerAt(t, eng, dir), testKey)
	raw, err := os.ReadFile(filepath.Join(dir, "claims.json"))
	if err != nil {
		t.Fatalf("read claims.json: %v", err)
	}
	if strings.Contains(string(raw), "cpu_weight") {
		t.Fatalf("claims.json %s names a weight, want the record of a node without the field", raw)
	}
	restarted := newTestManagerAt(t, eng, dir)
	if err := restarted.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	runLiveness(t, restarted)
	if calls := eng.weightVerbs(); len(calls) != 0 {
		t.Errorf("vm cgroup calls %v, want none", calls)
	}
	if got, ok := restarted.Sandbox(sb.ID); !ok || got.CPUWeight != 0 {
		t.Errorf("root read %v weight %d, want the default", ok, got.CPUWeight)
	}
}

func TestARestartFindsAWeightTheVMNeverTook(t *testing.T) {
	eng, dir := newFakeEngine(), t.TempDir()
	m := newTestManagerAt(t, eng, dir)
	sb := mustClaim(t, m, testKey)
	eng.weightErr = errors.New("cocoon vm cgroup: exit status 1")
	if err := m.SetCPUWeight(t.Context(), sb.ID, heavy); err == nil {
		t.Fatal("set cpu weight reported success on a failing cocoon")
	}
	restarted := newTestManagerAt(t, eng, dir)
	if err := restarted.Reconcile(t.Context()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	eng.edit(func() { eng.weightErr = nil })
	runLiveness(t, restarted)
	assertWeight(t, restarted, sb, heavy)
}

func TestSetCPUWeightReachesTheVMWithoutWakingIt(t *testing.T) {
	tests := []struct {
		name      string
		hibernate bool
		weights   []int
	}{
		{"running claim set", false, []int{heavy}},
		{"running claim replaced", false, []int{heavy, light}},
		{"running claim reset", false, []int{heavy, 0}},
		{"hibernated claim set", true, []int{heavy}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := newTestManager(t, eng)
			sb := mustClaim(t, m, testKey)
			if tt.hibernate {
				hibernateClaim(t, m, sb)
			}
			for _, w := range tt.weights {
				mustSetCPUWeight(t, m, sb.ID, w)
			}
			want := tt.weights[len(tt.weights)-1]
			assertWeight(t, m, sb, want)
			if len(eng.weightVerbs()) != len(tt.weights) {
				t.Errorf("vm cgroup calls %v, want one per set", eng.weightVerbs())
			}
			if !tt.hibernate {
				return
			}
			if hibernated(m) != 1 {
				t.Error("set cpu weight woke the hibernated claim")
			}
			wakeForTest(t, m, sb)
			assertWeight(t, m, sb, want)
		})
	}
}

func TestSetCPUWeightOnARowedClaimRewritesTheRowAndItsWakeAppliesIt(t *testing.T) {
	tests := []struct {
		name    string
		cluster func(*testing.T) *failoverCluster
		follow  func(*testing.T, *Manager, *types.Sandbox)
		verbs   int
	}{
		{"archive row", newFailoverCluster, mustArchive, 0},
		{"replica row", newReplicaCluster, func(t *testing.T, m *Manager, sb *types.Sandbox) {
			replicateNow(t, m, sb)
			hibernateClaim(t, m, sb)
		}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.cluster(t)
			a := c.node(t, "a", t.TempDir(), keepAnHour)
			sb := mustClaim(t, a, testKey)
			tt.follow(t, a, sb)
			before, _ := a.Sandbox(sb.ID)
			mustSetCPUWeight(t, a, sb.ID, heavy)
			if got := rowClaim(t, c, sb).CPUWeight; got != heavy {
				t.Errorf("row weight %d, want %d", got, heavy)
			}
			if after, _ := a.Sandbox(sb.ID); after.Hibernated != before.Hibernated || after.Archived != before.Archived {
				t.Errorf("hibernated %v archived %v after the set, want %v %v kept", after.Hibernated, after.Archived, before.Hibernated, before.Archived)
			}
			if calls := fakeOf(a).weightVerbs(); len(calls) != tt.verbs {
				t.Errorf("vm cgroup calls %v, want %d", calls, tt.verbs)
			}
			wakeForTest(t, a, sb)
			assertWeight(t, a, sb, heavy)
		})
	}
}

func TestAnAdoptedClaimWakesWithItsWeight(t *testing.T) {
	c := newFailoverCluster(t)
	a, b := c.pair(t)
	sb := mustProvision(t, a, testKey, ClaimOptions{CPUWeight: heavy})
	mustArchive(t, a, sb)
	c.expire("a")
	mustAdopt(t, b, sb, "adopt")
	adopted, _ := b.byID(sb.ID)
	wakeForTest(t, b, sb)
	assertWeight(t, b, adopted, heavy)
}

func TestASetCPUWeightDuringAnArchiveWakeReachesTheWokenVM(t *testing.T) {
	c := newFailoverCluster(t)
	c.noArchives = true
	a := c.node(t, "a", t.TempDir(), keepAnHour)
	eng := fakeOf(a)
	sb := mustProvision(t, a, testKey, ClaimOptions{CPUWeight: heavy})
	mustArchive(t, a, sb)
	stall := make(chan struct{})
	eng.edit(func() { eng.cloneStall = stall })
	clones := eng.cloneCount()
	woke := goErr(func() error { return a.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}) })
	waitFor(t, func() bool { return eng.cloneCount() > clones })
	set := goErr(func() error { return a.SetCPUWeight(t.Context(), sb.ID, light) })
	waitFor(t, func() bool { return a.cpuWeight(sb) == light })
	close(stall)
	if err := errors.Join(<-woke, <-set); err != nil {
		t.Fatalf("wake and set: %v", err)
	}
	assertWeight(t, a, sb, light)
}

func TestAWeightCallInFlightHoldsUpNoOtherCallOnTheClaim(t *testing.T) {
	for _, put := range []bool{false, true} {
		t.Run(fmt.Sprintf("put=%v", put), func(t *testing.T) {
			eng, m, _ := warmedPool(t, 1)
			called, finish := holdWeightCall(t, eng)
			claimed, want := heavy, heavy
			if put {
				claimed, want = 0, light
			}
			sb, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{CPUWeight: claimed})
			if err != nil {
				t.Fatalf("claim: %v", err)
			}
			set := goErr(func() error {
				if !put {
					return nil
				}
				return m.SetCPUWeight(t.Context(), sb.ID, light)
			})
			await(t, called, "vm cgroup never ran")
			served := make(chan struct{})
			go func() {
				defer close(served)
				if _, wakeErr := m.wakeResolved(t.Context(), sb); wakeErr != nil {
					t.Errorf("exec path during the weight call: %v", wakeErr)
				}
				if envErr := m.PatchEnv(t.Context(), sb.ID, types.EnvPatch{"SEEN": {Value: "yes"}}, ""); envErr != nil {
					t.Errorf("guest env change during the weight call: %v", envErr)
				}
				if metaErr := m.SetInstanceMetadata(t.Context(), sb.ID, []byte("{}")); metaErr != nil {
					t.Errorf("instance metadata during the weight call: %v", metaErr)
				}
			}()
			await(t, served, "the claim's other calls waited for the weight call")
			finish()
			if err := <-set; err != nil {
				t.Errorf("set cpu weight: %v", err)
			}
			waitFor(t, func() bool { return eng.weightOf(sb.VMName) == want })
			assertWeight(t, m, sb, want)
		})
	}
}

func TestTwoSetCPUWeightsEndAtTheLaterCommittedOne(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustClaim(t, m, testKey)
	called, finish := holdWeightCall(t, eng)
	set := goErr(func() error { return m.SetCPUWeight(t.Context(), sb.ID, heavy) })
	await(t, called, "vm cgroup never ran")
	mustSetCPUWeight(t, m, sb.ID, light)
	finish()
	if err := <-set; err != nil {
		t.Fatalf("the earlier set: %v", err)
	}
	assertWeight(t, m, sb, light)
	want := []string{sb.VMName + " 50", sb.VMName + " 500", sb.VMName + " 50"}
	if calls := eng.weightVerbs(); !slices.Equal(calls, want) {
		t.Errorf("vm cgroup calls %v, want %v", calls, want)
	}
}

func TestASetCPUWeightOutlivesWhatChangesTheVMDuringItsCall(t *testing.T) {
	tests := []struct {
		name       string
		hibernated bool
		during     func(*testing.T, *Manager, *types.Sandbox)
		want       error
	}{
		{"hibernate", false, hibernateClaim, nil},
		{"wake", true, wakeForTest, nil},
		{"archive", false, mustArchive, nil},
		{"archive and wake", false, func(t *testing.T, m *Manager, sb *types.Sandbox) {
			mustArchive(t, m, sb)
			wakeForTest(t, m, sb)
		}, nil},
		{"resize", true, func(t *testing.T, m *Manager, sb *types.Sandbox) { mustResize(t, m, sb.ID, types.SizeXLarge) }, nil},
		{"restart", false, func(t *testing.T, m *Manager, sb *types.Sandbox) {
			killVMM(fakeOf(m), sb.VMName)
			runLiveness(t, m)
		}, nil},
		{"release", false, mustRelease, ErrUnknownSandbox},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := newResizeManager(t, eng, "")
			editView(m, func(v *configView) { v.vmmRestart = types.VMMRestartCold })
			sb := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
			if tt.hibernated {
				hibernateClaim(t, m, sb)
			}
			called, finish := holdWeightCall(t, eng)
			set := goErr(func() error { return m.SetCPUWeight(t.Context(), sb.ID, light) })
			await(t, called, "vm cgroup never ran")
			tt.during(t, m, sb)
			finish()
			if err := <-set; !errors.Is(err, tt.want) {
				t.Fatalf("set cpu weight = %v, want %v", err, tt.want)
			}
			if tt.want != nil {
				return
			}
			wakeForTest(t, m, sb)
			held, _ := m.byID(sb.ID)
			assertWeight(t, m, held, light)
		})
	}
}

func TestASetCPUWeightThatMeetsALiveMoveFollowsTheClaim(t *testing.T) {
	mc := newMoveCluster(t)
	sb := mustProvision(t, mc.s, testKey, ClaimOptions{CPUWeight: heavy})
	called, finish := holdWeightCall(t, fakeOf(mc.s))
	set := goErr(func() error { return mc.s.SetCPUWeight(t.Context(), sb.ID, light) })
	await(t, called, "vm cgroup never ran")
	mustMove(t, mc, sb.ID)
	finish()
	if err := <-set; !errors.Is(err, ErrUnknownSandbox) {
		t.Errorf("set cpu weight on the source = %v, want ErrUnknownSandbox", err)
	}
	moved, ok := mc.t.byID(sb.ID)
	if !ok {
		t.Fatal("the target does not hold the claim")
	}
	assertWeight(t, mc.t, moved, light)
}

func TestAWeightCallThatLosesItsVMWarnsNobody(t *testing.T) {
	for name, during := range map[string]func(*testing.T, *Manager, *types.Sandbox){"release": mustRelease, "archive": mustArchive} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				eng, m, _ := warmedPool(t, 1)
				called, finish := holdWeightCall(t, eng)
				sb, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{CPUWeight: heavy})
				if err != nil {
					t.Fatalf("claim: %v", err)
				}
				await(t, called, "vm cgroup never ran")
				logs := captureLogs(t)
				during(t, m, sb)
				finish()
				synctest.Wait()
				if out := logs.String(); strings.Contains(out, "settleCPUWeight") {
					t.Errorf("logs %s, want no weight warning", out)
				}
			})
		})
	}
}

func TestASetCPUWeightAppliesAfterItsCallerHangsUp(t *testing.T) {
	for _, rowed := range []bool{false, true} {
		t.Run(fmt.Sprintf("rowed=%v", rowed), func(t *testing.T) {
			c := newReplicaCluster(t)
			a := c.node(t, "a", t.TempDir(), keepAnHour)
			sb := mustProvision(t, a, testKey, ClaimOptions{CPUWeight: heavy})
			if rowed {
				replicateNow(t, a, sb)
				hibernateClaim(t, a, sb)
			}
			a.archives = &hookRegistry{Registry: c.reg}
			ctx, hangUp := context.WithCancel(t.Context())
			sb.Transition.Lock()
			set := goErr(func() error { return a.SetCPUWeight(ctx, sb.ID, 0) })
			waitFor(t, func() bool { return a.cpuWeight(sb) == 0 })
			hangUp()
			sb.Transition.Unlock()
			if err := <-set; err != nil {
				t.Errorf("set cpu weight: %v", err)
			}
			assertWeight(t, a, sb, 0)
			if rowed && rowClaim(t, c, sb).CPUWeight != 0 {
				t.Errorf("row weight %d, want the default", rowClaim(t, c, sb).CPUWeight)
			}
		})
	}
}

func TestASetCPUWeightReachesTheVMWhenItsRowIsNotWritten(t *testing.T) {
	c := newReplicaCluster(t)
	a := c.node(t, "a", t.TempDir(), keepAnHour)
	sb := mustProvision(t, a, testKey, ClaimOptions{CPUWeight: heavy})
	replicateNow(t, a, sb)
	hibernateClaim(t, a, sb)
	a.archives = &hookRegistry{Registry: c.reg, failPut: true}
	if err := a.SetCPUWeight(t.Context(), sb.ID, 0); err == nil {
		t.Error("set cpu weight with the registry down succeeded")
	}
	assertWeight(t, a, sb, 0)
}

func TestTheLivenessPassSkipsAClaimItsCaptureHolds(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustClaim(t, m, testKey)
	mustSetCPUWeight(t, m, sb.ID, heavy)
	eng.edit(func() { delete(eng.weights, sb.VMName) })
	func() {
		sb.Transition.Lock()
		defer sb.Transition.Unlock()
		runLiveness(t, m)
	}()
	if calls := eng.weightVerbs(); len(calls) != 1 {
		t.Errorf("vm cgroup calls %v, want none for the busy claim", calls)
	}
	runLiveness(t, m)
	assertWeight(t, m, sb, heavy)
}

func TestTheLivenessPassRepairsItsOwnLateRetryAfterAReturnToTheDefault(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
	eng.edit(func() { delete(eng.weights, sb.VMName) })
	called, finish := holdWeightCall(t, eng)
	m.livenessOnce(t.Context())
	await(t, called, "vm cgroup never ran")
	mustSetCPUWeight(t, m, sb.ID, 0)
	func() {
		sb.Transition.Lock()
		defer sb.Transition.Unlock()
		finish()
		waitFor(t, func() bool { return !m.sweeps.liveness.Load() })
	}()
	if got := eng.weightOf(sb.VMName); got != heavy {
		t.Fatalf("vm weight %d after the late retry, want its stale %d", got, heavy)
	}
	runLiveness(t, m)
	assertWeight(t, m, sb, 0)
}

func TestTheLivenessPassUndoesAWeightItAppliedBeforeTheCommitFailed(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustClaim(t, m, testKey)
	var set <-chan error
	func() {
		m.store.writeMu.Lock()
		defer m.store.writeMu.Unlock()
		set = goErr(func() error { return m.SetCPUWeight(t.Context(), sb.ID, heavy) })
		waitFor(t, func() bool { return m.cpuWeight(sb) == heavy })
		runLiveness(t, m)
		breakStore(t, m)
	}()
	if err := <-set; err == nil {
		t.Fatal("set cpu weight reported success while the claim store was unwritable")
	}
	if got := eng.weightOf(sb.VMName); got != heavy {
		t.Fatalf("vm weight %d after the failed commit, want the pass's %d", got, heavy)
	}
	healStore(t, m)
	runLiveness(t, m)
	assertWeight(t, m, sb, 0)
}

func TestTheLivenessPassRetriesAFailedReturnToTheDefault(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
	eng.weightErr = errors.New("cocoon vm cgroup: exit status 1")
	if err := m.SetCPUWeight(t.Context(), sb.ID, 0); !errors.Is(err, eng.weightErr) {
		t.Fatalf("set cpu weight on a failing cocoon: %v, want its error", err)
	}
	eng.weightErr = nil
	runLiveness(t, m)
	assertWeight(t, m, sb, 0)
}

func TestTheLivenessPassUndoesAWeightSetOutsideTheAPI(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustClaim(t, m, testKey)
	eng.edit(func() { eng.weights[sb.VMName] = 900 })
	runLiveness(t, m)
	runLiveness(t, m)
	assertWeight(t, m, sb, 0)
	if calls, want := eng.weightVerbs(), []string{sb.VMName + " 0"}; !slices.Equal(calls, want) {
		t.Errorf("vm cgroup calls %v, want %v", calls, want)
	}
}

func TestSetCPUWeightKeepsTheRecordWhenCocoonFailsAndAResendApplies(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: light})
	eng.weightErr = errors.New("cocoon vm cgroup: exit status 1")
	if err := m.SetCPUWeight(t.Context(), sb.ID, heavy); !errors.Is(err, eng.weightErr) {
		t.Fatalf("set cpu weight on a failing cocoon: %v, want its error", err)
	}
	if got := journaled(t, m)[sb.ID].CPUWeight; got != heavy {
		t.Errorf("journaled weight %d, want %d held for a retry", got, heavy)
	}
	eng.weightErr = nil
	mustSetCPUWeight(t, m, sb.ID, heavy)
	assertWeight(t, m, sb, heavy)
}

func TestSetCPUWeightRollsBackOnPersistFailure(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustClaim(t, m, testKey)
	mustSetCPUWeight(t, m, sb.ID, heavy)
	breakStore(t, m)
	if err := m.SetCPUWeight(t.Context(), sb.ID, light); err == nil {
		t.Fatal("set cpu weight reported success while the claim store was unwritable")
	}
	healStore(t, m)
	assertWeight(t, m, sb, heavy)
	if calls := eng.weightVerbs(); len(calls) != 1 {
		t.Errorf("vm cgroup calls %v, want none for the undone set", calls)
	}
}

func TestSetCPUWeightRefusesAClaimItDoesNotHold(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	released := mustClaim(t, m, testKey)
	mustRelease(t, m, released)
	for _, id := range []string{"sb_missing", released.ID} {
		if err := m.SetCPUWeight(t.Context(), id, heavy); !errors.Is(err, ErrUnknownSandbox) {
			t.Errorf("set cpu weight of %s: %v, want ErrUnknownSandbox", id, err)
		}
	}
}

func TestAWeightNeedsACocoonWithVMCgroup(t *testing.T) {
	eng, m, _ := warmedPool(t, 1)
	held := mustProvision(t, m, testKey, ClaimOptions{})
	eng.weightSupportErr = errors.New("cpu_weight requires Cocoon >= v0.8.5; installed version is v0.8.4")
	_, warmErr := m.ClaimWarm(t.Context(), testKey, ClaimOptions{CPUWeight: heavy})
	_, provisionErr := m.ClaimProvision(t.Context(), testKey, ClaimOptions{CPUWeight: heavy})
	setErr := m.SetCPUWeight(t.Context(), held.ID, heavy)
	for name, err := range map[string]error{"warm claim": warmErr, "provision": provisionErr, "set": setErr} {
		if !errors.Is(err, ErrNoCPUWeight) {
			t.Errorf("%s on an older cocoon: %v, want ErrNoCPUWeight", name, err)
		}
	}
	if got := warmLen(m, testKey); got != 1 {
		t.Errorf("warm %d, want the refused claim to take none", got)
	}
	assertWeight(t, m, held, 0)
}

func TestAForkChildStartsAtTheDefaultWeight(t *testing.T) {
	for _, hibernate := range []bool{false, true} {
		m := newTestManager(t, newFakeEngine())
		parent := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
		if hibernate {
			hibernateClaim(t, m, parent)
		}
		for _, child := range mustFork(t, m, parent, 2, time.Hour, "", "") {
			assertWeight(t, m, child, 0)
		}
		assertWeight(t, m, parent, heavy)
	}
}

func TestACheckpointBranchStartsAtTheDefaultWeight(t *testing.T) {
	for _, hibernate := range []bool{false, true} {
		m := newTestManager(t, newFakeEngine())
		src := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
		if hibernate {
			hibernateClaim(t, m, src)
		}
		ck := mustCheckpoint(t, m, src, "", "")
		branch, err := m.ClaimCheckpoint(t.Context(), ck.ID, ClaimOptions{TTL: time.Hour})
		if err != nil {
			t.Fatalf("claim checkpoint: %v", err)
		}
		assertWeight(t, m, branch, 0)
		assertWeight(t, m, src, heavy)
	}
}

func TestMoveHoldsOffWeightChangesAndCarriesTheWeight(t *testing.T) {
	mc := newMoveCluster(t)
	sb := mustProvision(t, mc.s, testKey, ClaimOptions{CPUWeight: heavy})
	mc.p.commitHook = func(int) error {
		set := goErr(func() error { return mc.s.SetCPUWeight(t.Context(), sb.ID, light) })
		select {
		case err := <-set:
			if !errors.Is(err, ErrEvacuating) {
				t.Errorf("set cpu weight during the final round: %v, want ErrEvacuating", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("set cpu weight waited for the final round to end")
		}
		return nil
	}
	mustMove(t, mc, sb.ID)
	moved, ok := mc.t.byID(sb.ID)
	if !ok {
		t.Fatal("the target does not hold the claim")
	}
	assertWeight(t, mc.t, moved, heavy)
}

func mustSetCPUWeight(t *testing.T, m *Manager, id string, weight int) {
	t.Helper()
	if err := m.SetCPUWeight(t.Context(), id, weight); err != nil {
		t.Fatalf("set cpu weight %d: %v", weight, err)
	}
}

func assertWeight(t *testing.T, m *Manager, sb *types.Sandbox, want int) {
	t.Helper()
	m.mu.Lock()
	vmName := sb.VMName
	m.mu.Unlock()
	if got := fakeOf(m).weightOf(vmName); got != want {
		t.Errorf("vm %s has weight %d, want %d", vmName, got, want)
	}
	if got := journaled(t, m)[sb.ID].CPUWeight; got != want {
		t.Errorf("journaled weight %d, want %d", got, want)
	}
	if got, ok := m.Sandbox(sb.ID); !ok || got.CPUWeight != want {
		t.Errorf("root read %v weight %d, want %d", ok, got.CPUWeight, want)
	}
}

func holdWeightCall(t *testing.T, eng *fakeEngine) (called <-chan struct{}, finish func()) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	eng.edit(func() {
		eng.weightHook = func() {
			if held.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		}
	})
	finish = sync.OnceFunc(func() { close(release) })
	t.Cleanup(finish)
	return entered, finish
}

func await(t *testing.T, done <-chan struct{}, failure string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal(failure)
	}
}

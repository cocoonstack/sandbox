package pool

import (
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/outbound/outboundtest"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

const (
	heavy = 500
	light = 50
)

func TestAProvisionedClaimCreatesItsVMWithTheWeight(t *testing.T) {
	tests := []struct {
		name  string
		key   types.PoolKey
		setup func(*testing.T, *fakeEngine) *Manager
	}{
		{"cold boot", testKey, func(t *testing.T, eng *fakeEngine) *Manager { return newTestManager(t, eng) }},
		{"golden clone", testKey, func(t *testing.T, eng *fakeEngine) *Manager {
			return newGoldenManager(t, eng, config.PoolSpec{PoolKey: testKey})
		}},
		{"windows cold boot", winKey, func(t *testing.T, eng *fakeEngine) *Manager {
			eng.sockRoot = outboundtest.SockRoot(t)
			return windowsManager(t, eng, config.PoolSpec{PoolKey: winKey, Egress: interceptPolicy()})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			m := tt.setup(t, eng)
			sb := mustProvision(t, m, tt.key, ClaimOptions{CPUWeight: heavy})
			assertWeight(t, m, sb, heavy)
			if calls := eng.weightVerbs(); len(calls) != 0 {
				t.Errorf("vm cgroup calls %v, want the create flag alone", calls)
			}
		})
	}
}

func TestAClaimOfAPromotedTemplateCreatesItsVMWithTheWeight(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	key, _ := mustPromote(t, m, mustClaim(t, m, testKey), "app", "")
	sb := mustProvision(t, m, key, ClaimOptions{CPUWeight: heavy, RequirePromoted: true})
	assertWeight(t, m, sb, heavy)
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
		warm, err := m.ClaimWarm(t.Context(), testKey, ClaimOptions{})
		if err != nil {
			t.Fatalf("warm claim: %v", err)
		}
		cold := mustProvision(t, m, testKey, ClaimOptions{})
		eng.edit(func() { eng.weights[warm.VMName] = 900 })
		runLiveness(t, m)
		hibernateClaim(t, m, cold)
		if err := m.Wake(t.Context(), cold.ID, Cred{Token: cold.Token}); err != nil {
			t.Fatalf("wake: %v", err)
		}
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
		if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
			t.Fatalf("wake: %v", err)
		}
		runLiveness(t, m)
		assertWeight(t, m, sb, heavy)
	})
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
			if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
				t.Fatalf("wake: %v", err)
			}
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
			if err := a.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
				t.Fatalf("wake: %v", err)
			}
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
	if err := b.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Fatalf("wake: %v", err)
	}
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
	woke, set := make(chan error, 1), make(chan error, 1)
	go func() { woke <- a.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}) }()
	waitFor(t, func() bool { return eng.cloneCount() > clones })
	go func() { set <- a.SetCPUWeight(t.Context(), sb.ID, 0) }()
	waitFor(t, func() bool { return a.cpuWeight(sb) == 0 })
	close(stall)
	if err := errors.Join(<-woke, <-set); err != nil {
		t.Fatalf("wake and set: %v", err)
	}
	assertWeight(t, a, sb, 0)
}

func TestSetCPUWeightKeepsTheRecordWhenCocoonFailsAndAResendApplies(t *testing.T) {
	eng := newFakeEngine()
	m := newTestManager(t, eng)
	sb := mustClaim(t, m, testKey)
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

func TestAForkChildInheritsTheParentsWeight(t *testing.T) {
	for _, hibernate := range []bool{false, true} {
		m := newTestManager(t, newFakeEngine())
		parent := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
		if hibernate {
			hibernateClaim(t, m, parent)
		}
		for _, child := range mustFork(t, m, parent, 2, time.Hour, "", "") {
			assertWeight(t, m, child, heavy)
		}
	}
}

func TestACheckpointBranchKeepsTheWeightCapturedWithIt(t *testing.T) {
	m := newTestManager(t, newFakeEngine())
	src := mustProvision(t, m, testKey, ClaimOptions{CPUWeight: heavy})
	ck := mustCheckpoint(t, m, src, "", "")
	mustSetCPUWeight(t, m, src.ID, light)
	branch, err := m.ClaimCheckpoint(t.Context(), ck.ID, ClaimOptions{TTL: time.Hour})
	if err != nil {
		t.Fatalf("claim checkpoint: %v", err)
	}
	assertWeight(t, m, branch, heavy)
}

func TestMoveHoldsOffWeightChangesAndCarriesTheWeight(t *testing.T) {
	mc := newMoveCluster(t)
	sb := mustProvision(t, mc.s, testKey, ClaimOptions{CPUWeight: heavy})
	mc.p.commitHook = func(int) error {
		set := make(chan error, 1)
		go func() { set <- mc.s.SetCPUWeight(t.Context(), sb.ID, light) }()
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
	if _, err := mc.s.Move(t.Context(), sb.ID, "b", time.Minute); err != nil {
		t.Fatalf("move: %v", err)
	}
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

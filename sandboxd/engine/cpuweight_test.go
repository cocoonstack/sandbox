package engine

import (
	"slices"
	"testing"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestCreateVerbsCarryTheCPUWeightOnlyWhenSet(t *testing.T) {
	key := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeSmall}
	e := newTestEngine()
	for name, args := range map[string]func(weight int) []string{
		"run":              func(w int) []string { return e.runColdArgs("sbx-1", key, "", false, w) },
		"clone from dir":   func(w int) []string { return e.cloneArgs("sbx-1", key, w, "--from-dir", "/goldens/g1") },
		"clone a snapshot": func(w int) []string { return e.cloneArgs("sbx-1", key, w, "ck_1") },
		"migrate receive":  func(w int) []string { return e.cloneFlags("sbx-1", key, nil, w) },
	} {
		t.Run(name, func(t *testing.T) {
			if bare := args(0); slices.Contains(bare, argCPUWeight) {
				t.Errorf("args without a weight %v carry the flag", bare)
			}
			weighted := args(500)
			i := slices.Index(weighted, argCPUWeight)
			if i < 0 || weighted[i+1] != "500" {
				t.Fatalf("args %v, want --cpu-weight 500", weighted)
			}
			if rest := slices.Delete(slices.Clone(weighted), i, i+2); !slices.Equal(rest, args(0)) {
				t.Errorf("args %v differ from the bare %v beyond the flag", weighted, args(0))
			}
		})
	}
}

func TestMigrateReceivePassesTheCPUWeight(t *testing.T) {
	cocoonCalls := traceCocoon(t, migrateCocoon)
	key := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeSmall}
	if _, err := newTestEngine().MigrateReceive(t.Context(), "/xfer/s1", "sbx-1", key, 500); err != nil {
		t.Fatalf("receive: %v", err)
	}
	want := []string{"vm migrate receive --from-dir /xfer/s1 --name sbx-1 --pull --output json --no-direct-io=false --cpu-weight 500"}
	if calls := cocoonCalls(); !slices.Equal(calls, want) {
		t.Errorf("cocoon calls\n%q\nwant\n%q", calls, want)
	}
}

func TestSetCPUWeightRunsVMCgroup(t *testing.T) {
	cocoonCalls := traceCocoon(t, "#!/bin/sh\necho \"$*\" >> \"$COCOON_TEST_TRACE\"\n")
	e := newTestEngine()
	for _, weight := range []int{500, 0} {
		if err := e.SetCPUWeight(t.Context(), "sbx-1", weight); err != nil {
			t.Fatalf("set %d: %v", weight, err)
		}
	}
	want := []string{"vm cgroup --cpu-weight 500 sbx-1", "vm cgroup --cpu-weight 0 sbx-1"}
	if calls := cocoonCalls(); !slices.Equal(calls, want) {
		t.Errorf("cocoon calls\n%q\nwant\n%q", calls, want)
	}
}

func TestListReadsTheCPUWeightCocoonRecords(t *testing.T) {
	fakeCocoon(t, `#!/bin/sh
echo '[{"id":"a","state":"running","config":{"cpu":2,"cpu_weight":500,"name":"sbx-1"}},{"id":"b","state":"running","config":{"cpu":2,"name":"sbx-2"}}]'
`)
	vms, err := newTestEngine().List(t.Context())
	if err != nil || len(vms) != 2 {
		t.Fatalf("list = %v, %v, want two VMs", vms, err)
	}
	if vms[0].Config.CPUWeight != 500 || vms[1].Config.CPUWeight != 0 {
		t.Errorf("weights %d and %d, want 500 and the absent default 0", vms[0].Config.CPUWeight, vms[1].Config.CPUWeight)
	}
}

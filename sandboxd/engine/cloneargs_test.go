package engine

import (
	"slices"
	"strconv"
	"testing"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestCloneAndRestoreArgsCarryTheRestoreModeOnlyWhenSet(t *testing.T) {
	noneKey := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeMedium}
	egressKey := types.PoolKey{Template: "rt:24.04", Net: types.NetEgress, Size: types.SizeMedium}
	cases := []struct {
		name string
		mode types.RestoreMode
		key  types.PoolKey
		want bool
	}{
		{"none lane carries the flag", types.RestoreMmap, noneKey, true},
		{"egress lane carries the flag", types.RestoreMmap, egressKey, true},
		{"unset mode adds nothing", "", noneKey, false},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			e := New("cocoon", []string{"br0"}, nil, false, false, tt.mode)
			for _, args := range [][]string{
				e.cloneArgs("sbx-1", tt.key, 0, "--from-dir", "/goldens/g1"),
				e.cloneArgs("sbx-1", tt.key, 0, "ck_1"),
				e.restoreCmdArgs("sbx-1", "sbx-hib-1"),
			} {
				i := slices.Index(args, "--restore-mode")
				if got := i >= 0; got != tt.want {
					t.Fatalf("args %v: restore-mode present=%v, want %v", args, got, tt.want)
				}
				if tt.want && args[i+1] != string(tt.mode) {
					t.Fatalf("args %v: mode %q, want %q", args, args[i+1], tt.mode)
				}
			}
		})
	}
}

func TestLifecycleArgsApplyDirectIOPolicy(t *testing.T) {
	key := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeMedium}
	for _, noDirectIO := range []bool{false, true} {
		t.Run(strconv.FormatBool(noDirectIO), func(t *testing.T) {
			e := New("cocoon", nil, nil, noDirectIO, false, "")
			want := "--no-direct-io=" + strconv.FormatBool(noDirectIO)
			cold := e.runColdArgs("sbx-1", key, "", false, 0)
			for _, args := range [][]string{
				cold,
				e.cloneArgs("sbx-1", key, 0, "--from-dir", "/goldens/g1"),
				e.cloneArgs("sbx-1", key, 0, "ck_1"),
			} {
				if !slices.Contains(args, want) {
					t.Errorf("args %v missing %q", args, want)
				}
			}
			if i := slices.Index(cold, "--nics"); i < 0 || i+1 == len(cold) || cold[i+1] != "0" {
				t.Errorf("none-lane cold args %v missing --nics 0", cold)
			}
		})
	}
}

func TestEgressVMsSpreadOverEveryConfiguredShard(t *testing.T) {
	shards := []string{"sbx0", "sbx1", "sbx2", "sbx3"}
	key := types.PoolKey{Template: "rt:24.04", Net: types.NetEgress, Size: types.SizeMedium}
	for name, tt := range map[string]struct {
		e    *Engine
		flag string
	}{
		"networks": {New("cocoon", nil, shards, false, false, ""), "--network"},
		"bridges":  {New("cocoon", shards, nil, false, false, ""), "--bridge"},
	} {
		t.Run(name, func(t *testing.T) {
			counts := map[string]int{}
			for i := range 4000 {
				args := tt.e.cloneArgs("sbx-pool1-"+strconv.Itoa(i), key, 0, "--from-dir", "/goldens/g1")
				j := slices.Index(args, tt.flag)
				if j < 0 {
					t.Fatalf("args %v carry no %s", args, tt.flag)
				}
				counts[args[j+1]]++
			}
			for _, s := range shards {
				if counts[s] < 4000/len(shards)/2 {
					t.Errorf("shard %s got %d of 4000, want a fair share: %v", s, counts[s], counts)
				}
			}
		})
	}
}

func TestNetArgsHonorsTheLaneAndTheAttachment(t *testing.T) {
	none := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeMedium}
	egress := types.PoolKey{Template: "rt:24.04", Net: types.NetEgress, Size: types.SizeMedium}

	if args := New("cocoon", nil, []string{"cni"}, false, false, "").netArgs("sbx-1", none, false); len(args) != 0 {
		t.Errorf("none lane took an attachment: %v", args)
	}
	if args := New("cocoon", []string{"br0"}, nil, false, false, "").netArgs("sbx-1", egress, false); !slices.Equal(args, []string{"--bridge", "br0"}) {
		t.Errorf("bridge lane args = %v", args)
	}
	if args := New("cocoon", nil, []string{"cocoon-dhcp"}, false, false, "").netArgs("sbx-1", egress, false); !slices.Equal(args, []string{"--network", "cocoon-dhcp"}) {
		t.Errorf("single-network args = %v", args)
	}
}

func TestNoBalloonReachesColdBootsOnly(t *testing.T) {
	key := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeSmall}
	for _, noBalloon := range []bool{false, true} {
		t.Run(strconv.FormatBool(noBalloon), func(t *testing.T) {
			e := New("cocoon", nil, nil, false, noBalloon, "")
			if got := slices.Contains(e.runColdArgs("sbx-1", key, "", false, 0), "--no-balloon"); got != noBalloon {
				t.Errorf("cold args carry --no-balloon = %v, want %v", got, noBalloon)
			}
			if slices.Contains(e.cloneArgs("sbx-1", key, 0, "--from-dir", "/goldens/g1"), "--no-balloon") {
				t.Error("clone args carry --no-balloon; clones inherit it from the golden")
			}
		})
	}
}

func TestWindowsReachesColdBootsOnly(t *testing.T) {
	key := types.PoolKey{Template: "win:11", Net: types.NetNone, Size: types.SizeLarge}
	e := newTestEngine()
	for _, windows := range []bool{false, true} {
		if got := slices.Contains(e.runColdArgs("sbx-1", key, "", windows, 0), "--windows"); got != windows {
			t.Errorf("cold args carry --windows = %v, want %v", got, windows)
		}
	}
	for _, args := range [][]string{
		e.cloneArgs("sbx-1", key, 0, "--from-dir", "/goldens/g1"),
		e.restoreCmdArgs("sbx-1", "sbx-hib-1"),
	} {
		if slices.Contains(args, "--windows") {
			t.Errorf("args %v carry --windows; clones and restores inherit it from the VM config", args)
		}
	}
}

func TestColdArgsSizeTheDiskOnlyWhenAsked(t *testing.T) {
	key := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeSmall}
	e := newTestEngine()
	if args := e.runColdArgs("sbx-1", key, "", false, 0); slices.Contains(args, "--storage") {
		t.Errorf("unsized cold args %v carry --storage, want cocoon's default disk", args)
	}
	for _, storage := range []string{"40G", "40Gi"} {
		args := e.runColdArgs("sbx-1", key, storage, false, 0)
		if i := slices.Index(args, "--storage"); i < 0 || args[i+1] != storage {
			t.Errorf("sized cold args %v, want --storage %s verbatim", args, storage)
		}
	}
	if slices.Contains(e.cloneArgs("sbx-1", key, 0, "--from-dir", "/goldens/g1"), "--storage") {
		t.Error("clone args carry --storage; clones inherit the golden's disk")
	}
}

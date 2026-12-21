package pool

import (
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

var winKey = types.PoolKey{Template: "win:11", Net: types.NetNone, Size: types.SizeLarge}

func TestWindowsGoldenBuildUsesTheWindowsForms(t *testing.T) {
	eng := newFakeEngine()
	m := windowsManager(t, eng, config.PoolSpec{PoolKey: winKey, Warm: 1, Warmup: []string{"cmd", "/c", "ver"}, Egress: interceptPolicy()})
	final := buildGoldenAt(t, m, winKey, "")
	if !slices.Equal(eng.coldWindows, []bool{true}) || !slices.Equal(eng.warmupWindows, []bool{true}) || !slices.Equal(eng.caWindows, []bool{true}) {
		t.Errorf("windows flags: cold %v, warmup %v, ca %v, want one true each", eng.coldWindows, eng.warmupWindows, eng.caWindows)
	}
	if eng.settles != 0 {
		t.Errorf("settles = %d, want the systemctl settle skipped", eng.settles)
	}
	stamp, err := os.ReadFile(final + goldenStampSuffix)
	if err != nil || !slices.Contains(strings.Split(string(stamp), "\x00"), "windows") {
		t.Errorf("stamp = %q (%v), want a windows field", stamp, err)
	}
}

func TestLinuxGoldenBuildKeepsTheLinuxFormsBesideAWindowsTemplate(t *testing.T) {
	eng := newFakeEngine()
	m := windowsManager(t, eng, config.PoolSpec{PoolKey: testKey, Warm: 1, Warmup: []string{"true"}, Egress: interceptPolicy()})
	buildGoldenAt(t, m, testKey, "")
	if !slices.Equal(eng.coldWindows, []bool{false}) || !slices.Equal(eng.warmupWindows, []bool{false}) || !slices.Equal(eng.caWindows, []bool{false}) {
		t.Errorf("windows flags: cold %v, warmup %v, ca %v, want one false each", eng.coldWindows, eng.warmupWindows, eng.caWindows)
	}
	if eng.settles != 1 {
		t.Errorf("settles = %d, want 1", eng.settles)
	}
}

func TestGoldenStampStaysAdoptableForTemplatesOutsideTheWindowsList(t *testing.T) {
	plain := newTestManager(t, newFakeEngine(), config.PoolSpec{PoolKey: testKey, Warm: 1})
	listed := windowsManager(t, newFakeEngine(), config.PoolSpec{PoolKey: testKey, Warm: 1}, config.PoolSpec{PoolKey: winKey, Warm: 1})
	const want = "\x00\x00img"
	if got := plain.goldenStamp(plain.view.Load(), testKey, "img"); got != want {
		t.Errorf("linux stamp = %q, want the pinned %q", got, want)
	}
	if got := listed.goldenStamp(listed.view.Load(), testKey, "img"); got != want {
		t.Errorf("linux stamp beside a windows template = %q, want %q", got, want)
	}
	if got, bare := listed.goldenStamp(listed.view.Load(), winKey, "img"), plain.goldenStamp(plain.view.Load(), winKey, "img"); got == bare || got != want+"\x00windows" {
		t.Errorf("windows stamp = %q, bare stamp %q, want %q", got, bare, want+"\x00windows")
	}
}

func TestColdClaimOfAWindowsTemplateBootsWindowsAndRefusesASmallSize(t *testing.T) {
	eng := newFakeEngine()
	m := windowsManager(t, eng, config.PoolSpec{PoolKey: winKey, Warm: 1, Egress: interceptPolicy()})
	sb, err := m.provisionCold(t.Context(), winKey)
	if err != nil {
		t.Fatalf("cold provision: %v", err)
	}
	m.destroy(t.Context(), sb.VMName)
	if !slices.Equal(eng.coldWindows, []bool{true}) || !slices.Equal(eng.caWindows, []bool{true}) {
		t.Errorf("windows flags: cold %v, ca %v, want one true each", eng.coldWindows, eng.caWindows)
	}
	small := types.PoolKey{Template: winKey.Template, Net: types.NetNone, Size: types.SizeSmall}
	_, err = m.ClaimProvision(t.Context(), small, ClaimOptions{})
	if !errors.Is(err, ErrWindowsUnsupported) || !strings.Contains(err.Error(), `template "win:11"`) || !strings.Contains(err.Error(), `size "small"`) {
		t.Errorf("small cold claim = %v, want ErrWindowsUnsupported naming the template and size", err)
	}
	if len(eng.colds) != 1 {
		t.Errorf("cold boots = %d, want the refused claim to boot nothing", len(eng.colds))
	}
}

func TestPutPoolsRefusesAWindowsTemplateBelowTheMemoryFloor(t *testing.T) {
	m := windowsManager(t, newFakeEngine())
	for _, size := range []types.Size{types.SizeSmall, types.SizeMedium} {
		_, err := m.desiredPools([]config.PoolSpec{{Template: "win:11", Size: size, Warm: 1}})
		if !errors.Is(err, ErrWindowsUnsupported) {
			t.Errorf("size %s: %v, want ErrWindowsUnsupported", size, err)
		}
	}
	for _, spec := range []config.PoolSpec{
		{Template: "win:11", Size: types.SizeMedium4G, Warm: 1},
		{Template: "rt:24.04", Size: types.SizeSmall, Warm: 1},
	} {
		if _, err := m.desiredPools([]config.PoolSpec{spec}); err != nil {
			t.Errorf("pool %+v: %v, want accepted", spec.PoolKey, err)
		}
	}
}

func TestWindowsClaimsRefuseVolumesAtAdmissionAndLive(t *testing.T) {
	m := windowsManager(t, newFakeEngine())
	volumes := []types.Volume{{Name: "data"}}
	if _, err := m.ClaimProvision(t.Context(), winKey, ClaimOptions{Volumes: volumes}); !errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("claim with volumes = %v, want ErrWindowsUnsupported", err)
	}
	if _, err := m.ClaimWarm(t.Context(), winKey, ClaimOptions{Volumes: volumes}); !errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("warm claim with volumes = %v, want ErrWindowsUnsupported", err)
	}
	if _, err := m.ClaimProvision(t.Context(), testKey, ClaimOptions{Volumes: volumes}); !errors.Is(err, ErrVolumeUnavailable) {
		t.Errorf("linux claim with an unknown volume = %v, want ErrVolumeUnavailable", err)
	}
	sb := mustClaim(t, m, winKey)
	if _, err := m.SetVolumes(t.Context(), sb.ID, "", volumes); !errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("PUT volumes = %v, want ErrWindowsUnsupported", err)
	}
	if _, err := m.PatchVolumes(t.Context(), sb.ID, "", types.VolumePatch{Add: volumes}); !errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("PATCH volumes = %v, want ErrWindowsUnsupported", err)
	}
	if view, err := m.SetVolumes(t.Context(), sb.ID, "", []types.Volume{}); err != nil || len(view.Volumes) != 0 {
		t.Errorf("PUT an empty set = %+v, %v, want accepted", view, err)
	}
}

func TestWindowsClaimsRefusePromote(t *testing.T) {
	m := windowsManager(t, newFakeEngine())
	sb := mustClaim(t, m, winKey)
	if _, _, err := m.Promote(t.Context(), sb.ID, Cred{Token: sb.Token}, "tpl:win", ""); !errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("Promote of a windows claim = %v, want ErrWindowsUnsupported", err)
	}
}

func TestWindowsClaimsRefuseAResizeBelowTheMemoryFloor(t *testing.T) {
	eng := newFakeEngine()
	small := types.PoolKey{Template: "win:11", Net: types.NetNone, Size: types.SizeSmall}
	m := windowsManager(t, eng, config.PoolSpec{PoolKey: winKey}, config.PoolSpec{Template: "win:11", Net: types.NetNone, Size: types.SizeXLarge})
	sb := hibernatedClaim(t, m, winKey)
	m.mu.Lock()
	m.pools[small] = &pool{key: small}
	m.mu.Unlock()
	if err := m.Resize(t.Context(), sb.ID, types.SizeSmall); !errors.Is(err, ErrWindowsUnsupported) {
		t.Fatalf("Resize to small = %v, want ErrWindowsUnsupported", err)
	}
	got, _ := m.Sandbox(sb.ID)
	if got.Key != winKey || !got.Hibernated || len(eng.starts) != 0 {
		t.Errorf("summary %+v, starts %v; want the hibernated claim untouched and no cold boot", got, eng.starts)
	}
	if err := m.Resize(t.Context(), sb.ID, types.SizeXLarge); errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("Resize to xlarge = %v, want accepted at the floor", err)
	}
}

func windowsManager(t *testing.T, eng *fakeEngine, pools ...config.PoolSpec) *Manager {
	t.Helper()
	cfg := &config.Config{DataDir: t.TempDir(), Bridges: []string{"sbxbr0"}, EgressCA: writeTestEgressCA(t), WindowsTemplates: []string{"win:11"}, Pools: pools}
	return mustManager(t, cfg, eng)
}

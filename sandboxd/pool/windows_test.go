package pool

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/outbound"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

var winKey = types.PoolKey{Template: "win:11", Net: types.NetNone, Size: types.SizeLarge}

func TestWindowsGoldenBuildUsesTheWindowsForms(t *testing.T) {
	eng := newFakeEngine()
	eng.guestOS = "windows"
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
	linux := mustClaim(t, m, testKey)
	if _, _, err := m.Promote(t.Context(), linux.ID, Cred{Token: linux.Token}, winKey.Template, ""); !errors.Is(err, ErrWindowsUnsupported) {
		t.Errorf("Promote of a linux claim under a windows template name = %v, want ErrWindowsUnsupported", err)
	}
}

func TestRefillWaitsForDHCPOnlyForAWindowsCloneOfADirectLane(t *testing.T) {
	winEgress := types.PoolKey{Template: winKey.Template, Net: types.NetEgress, Size: types.SizeLarge}
	for _, tt := range []struct {
		name    string
		key     types.PoolKey
		locked  bool
		dhcpErr error
		waits   int
	}{
		{"windows on a direct lane", winEgress, false, nil, 1},
		{"windows on a direct lane with no lease", winEgress, false, errors.New("exit code 1"), 1},
		{"windows on a relay lane", winEgress, true, nil, 0},
		{"windows on the none lane", winKey, false, nil, 0},
		{"linux on a direct lane", egKey, false, nil, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			eng.dhcpErr = tt.dhcpErr
			if tt.key.Template == winKey.Template {
				eng.guestOS = "windows"
			}
			m := windowsManager(t, eng, config.PoolSpec{PoolKey: tt.key, Warm: 1})
			withOutbound(t, m, func(o *outbound.Options) { o.LockNIC = tt.locked })
			m.mu.Lock()
			m.pools[tt.key].goldenDir = "/goldens/x"
			m.mu.Unlock()
			m.refillOnce(t.Context())
			waitWarm(t, m, 1)
			eng.mu.Lock()
			defer eng.mu.Unlock()
			if len(eng.dhcpWaits) != tt.waits {
				t.Errorf("DHCP waits = %q, want %d before the clone joins the pool", eng.dhcpWaits, tt.waits)
			}
		})
	}
}

func TestProbeReadySendsOneResumeAfterTheProbeForAWindowsTemplateOnly(t *testing.T) {
	eng := newFakeEngine()
	m := windowsManager(t, eng)
	for _, tt := range []struct {
		template string
		resumes  int
	}{{"rt:24.04", 0}, {"win:11", 1}} {
		eng.mu.Lock()
		eng.resumes, eng.volumeOps = 0, nil
		eng.mu.Unlock()
		if _, err := m.probeReady(t.Context(), tt.template, "vm", "sock", time.Second); err != nil {
			t.Fatalf("%s: probeReady: %v", tt.template, err)
		}
		wantOps := []string{"probe"}
		if tt.resumes > 0 {
			wantOps = append(wantOps, "resume")
		}
		if eng.resumes != tt.resumes || !slices.Equal(eng.volumeOps, wantOps) {
			t.Errorf("%s: resumes %d, ops %v; want %d resumes in order %v", tt.template, eng.resumes, eng.volumeOps, tt.resumes, wantOps)
		}
	}
}

func TestAFailedResumeFailsAReadyVMAndDestroysIt(t *testing.T) {
	eng := newFakeEngine()
	eng.resumeErr = errors.New("resume: silkd unimplemented")
	m := windowsManager(t, eng)
	sb := &types.Sandbox{VMName: "win-vm", Key: winKey, VsockSocket: "sock"}
	_, err := m.readyVM(t.Context(), sb, time.Now().Add(time.Second))
	if err == nil || !strings.Contains(err.Error(), `template "win:11" is in windows_templates: resume`) {
		t.Fatalf("readyVM = %v, want the resume error naming windows_templates and the template", err)
	}
	if removed := eng.removedNames(); !slices.Equal(removed, []string{"win-vm"}) {
		t.Errorf("removed %v, want the VM destroyed as after a failed probe", removed)
	}
}

func TestAWindowsWakeRestoresAgainWhenTheGuestFailsOneResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eng := newFakeEngine()
		m := windowsManager(t, eng, config.PoolSpec{PoolKey: winKey})
		sb := hibernatedClaim(t, m, winKey)
		eng.mu.Lock()
		eng.resumes, eng.resumeFails = 0, 1
		eng.mu.Unlock()
		if sock, _, _, err := m.WakeAgentSocket(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil || sock == "" {
			t.Fatalf("wake: %q, %v", sock, err)
		}
		if len(eng.restores) != 2 || len(eng.starts) != 0 || eng.resumes != 2 {
			t.Errorf("restores=%d starts=%v resumes=%d, want a second restore, no cold boot and two resumes", len(eng.restores), eng.starts, eng.resumes)
		}
		if !slices.Contains(eng.stops, sb.VMName) {
			t.Errorf("stops %v, want %s stopped between the failed restore and the second", eng.stops, sb.VMName)
		}
	})
}

func TestReconcileResumesAWindowsWakeARestartCut(t *testing.T) {
	linKey := types.PoolKey{Template: "t", Net: types.NetNone, Size: types.SizeLarge}
	for _, tt := range []struct {
		key     types.PoolKey
		resumes int
	}{
		{winKey, 1},
		{linKey, 0},
	} {
		eng := newFakeEngine()
		dir := t.TempDir()
		m := windowsManagerAt(t, eng, dir, config.PoolSpec{PoolKey: tt.key})
		sb := hibernatedClaim(t, m, tt.key)
		eng.mu.Lock()
		delete(eng.stopped, sb.VMName)
		eng.resumes = 0
		eng.mu.Unlock()

		m2 := windowsManagerAt(t, eng, dir, config.PoolSpec{PoolKey: tt.key})
		if err := m2.Reconcile(t.Context()); err != nil {
			t.Fatalf("%s: reconcile: %v", tt.key.Template, err)
		}
		eng.mu.Lock()
		resumes := eng.resumes
		eng.mu.Unlock()
		if resumes != tt.resumes {
			t.Errorf("%s: %d resumes at reconcile, want %d", tt.key.Template, resumes, tt.resumes)
		}
	}
}

func TestWindowsGoldenBuildChecksTheGuestOS(t *testing.T) {
	for _, tt := range []struct {
		name     string
		template string
		guestOS  string
		want     string
	}{
		{"listed windows", "win:11", "windows", ""},
		{"unlisted windows", "rt:24.04", "windows", `template "rt:24.04" is not in windows_templates but its guest answers os "windows"`},
		{"unlisted linux", "rt:24.04", "linux", ""},
		{"unlisted legacy", "rt:24.04", "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			eng := newFakeEngine()
			eng.guestOS = tt.guestOS
			key := types.PoolKey{Template: tt.template, Net: types.NetNone, Size: types.SizeLarge}
			m := windowsManager(t, eng, config.PoolSpec{PoolKey: key, Warm: 1})
			err := m.buildGoldenSteps(t.Context(), m.view.Load(), &pool{key: key}, "sbx-gb-"+key.Hash(), "snap", filepath.Join(m.goldensDir(), key.Hash()), "img")
			switch {
			case tt.want == "" && err != nil:
				t.Errorf("build = %v, want it to pass", err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Errorf("build = %v, want %q", err, tt.want)
			}
		})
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
	return windowsManagerAt(t, eng, t.TempDir(), pools...)
}

func windowsManagerAt(t *testing.T, eng *fakeEngine, dataDir string, pools ...config.PoolSpec) *Manager {
	t.Helper()
	cfg := &config.Config{DataDir: dataDir, Bridges: []string{"sbxbr0"}, EgressCA: writeTestEgressCA(t), WindowsTemplates: []string{"win:11"}, Pools: pools}
	return mustManager(t, cfg, eng)
}

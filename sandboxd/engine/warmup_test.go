package engine

import (
	"errors"
	"slices"
	"testing"
)

func TestWarmupForcesTheLinuxPathOnlyOffWindows(t *testing.T) {
	for _, tt := range []struct {
		name    string
		windows bool
		wantEnv bool
	}{
		{"linux", false, true},
		{"windows", true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake, path := newFakeSilkd(t)
			if err := newTestEngine().Warmup(t.Context(), path, []string{"python", "-c", "pass"}, tt.windows); err != nil {
				t.Fatalf("Warmup: %v", err)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if want := []string{"python", "-c", "pass"}; !slices.Equal(fake.execArgv, want) {
				t.Errorf("argv %v, want %v", fake.execArgv, want)
			}
			if got := fake.execEnv["PATH"] != ""; got != tt.wantEnv {
				t.Errorf("exec env %v: PATH forced = %v, want %v", fake.execEnv, got, tt.wantEnv)
			}
		})
	}
}

func TestWaitDHCPRunsOnePowerShellLoopAndFailsOnItsExitCode(t *testing.T) {
	fake, path := newFakeSilkd(t)
	e := newTestEngine()
	if err := e.WaitDHCP(t.Context(), path); err != nil {
		t.Fatalf("WaitDHCP: %v", err)
	}
	fake.mu.Lock()
	want := []string{"powershell.exe", "-NoProfile", "-NonInteractive", "-Command", dhcpLeaseScript}
	if !slices.Equal(fake.execArgv, want) || fake.execEnv["PATH"] != "" {
		t.Errorf("argv %q, env %v; want %q with no PATH forced", fake.execArgv, fake.execEnv, want)
	}
	fake.execCode = 1
	fake.mu.Unlock()
	if _, ok := errors.AsType[*guestExitError](e.WaitDHCP(t.Context(), path)); !ok {
		t.Error("WaitDHCP after the loop gave up returned no guest exit error")
	}
}

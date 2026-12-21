package engine

import (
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

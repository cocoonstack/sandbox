package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestBelowFloorComparesReleasesAndLeavesOthersUnknown(t *testing.T) {
	tests := []struct {
		v     string
		below bool
		known bool
	}{
		{"v0.6.9", false, true},
		{"v0.6.10", false, true},
		{"v0.7.0", false, true},
		{"v0.6.8", true, true},
		{"v0.5.2", true, true},
		{"v0.4.9", true, true},
		{"v1.0.0", false, true},
		{"v0.10.0", false, true},
		{"dev", false, false},
		{"unknown", false, false},
		{"v0.5", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.v, func(t *testing.T) {
			below, known := belowFloor(tt.v, requiredFloor)
			if below != tt.below || known != tt.known {
				t.Errorf("belowFloor(%q) = (%v, %v), want (%v, %v)", tt.v, below, known, tt.below, tt.known)
			}
		})
	}
}

func TestFeatureSupportFollowsTheCocoonVersion(t *testing.T) {
	liveVolume, migrate, resize, cpuWeight := (*Engine).CheckLiveVolumeSupport, (*Engine).CheckMigrateSupport, (*Engine).CheckResizeSupport, (*Engine).CheckCPUWeightSupport
	for _, tt := range []struct {
		check         func(*Engine, context.Context) error
		floor         string
		version       string
		fail, allowed bool
	}{
		{liveVolume, liveVolumeFloor, "v0.7.1", false, false},
		{liveVolume, liveVolumeFloor, "v0.7.2-rc.1", false, false},
		{liveVolume, liveVolumeFloor, "v0.7.2", false, true},
		{liveVolume, liveVolumeFloor, "v0.8.0", false, true},
		{liveVolume, liveVolumeFloor, "dev", false, true},
		{liveVolume, liveVolumeFloor, "v0.7.2", true, false},
		{migrate, migrateFloor, "v0.7.6", false, false},
		{migrate, migrateFloor, "v0.7.7", false, true},
		{migrate, migrateFloor, "unknown", false, true},
		{migrate, migrateFloor, "v0.7.7", true, false},
		{resize, resizeFloor, "v0.8.0", false, false},
		{resize, resizeFloor, "v0.8.1", false, true},
		{resize, resizeFloor, "v0.8.1", true, false},
		{cpuWeight, cpuWeightFloor, "v0.8.4", false, false},
		{cpuWeight, cpuWeightFloor, "v0.8.5", false, true},
		{cpuWeight, cpuWeightFloor, "v0.8.5", true, false},
	} {
		t.Run(fmt.Sprintf("floor=%s/%s/fail=%v", tt.floor, tt.version, tt.fail), func(t *testing.T) {
			t.Setenv("COCOON_TEST_VERSION", tt.version)
			t.Setenv("COCOON_TEST_VERSION_FAIL", "")
			if tt.fail {
				t.Setenv("COCOON_TEST_VERSION_FAIL", "1")
			}
			fakeCocoon(t, `#!/bin/sh
if [ "$#" != 1 ] || [ "$1" != version ]; then exit 2; fi
if [ -n "$COCOON_TEST_VERSION_FAIL" ]; then echo /private/cocoon >&2; exit 1; fi
printf 'Version: %s\n' "$COCOON_TEST_VERSION"
`)
			err := tt.check(newTestEngine(), t.Context())
			if tt.allowed {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.floor) || strings.Contains(err.Error(), "/private") {
				t.Fatalf("error %v", err)
			}
		})
	}
}

func TestVersionQueriesCocoonOnce(t *testing.T) {
	t.Setenv("COCOON_TEST_VERSION_FAIL", "")
	fakeCocoon(t, `#!/bin/sh
if [ -n "$COCOON_TEST_VERSION_FAIL" ]; then exit 1; fi
printf 'Version: v0.7.2\n'
`)
	eng := newTestEngine()
	if _, err := eng.cocoonVersion(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("COCOON_TEST_VERSION_FAIL", "1")
	if v, err := eng.cocoonVersion(t.Context()); err != nil || v != "v0.7.2" {
		t.Fatalf("cached version %q, %v", v, err)
	}
}

package pool

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestDiskUnderReserveRefusesClaimsAndWakesUntilItRecovers(t *testing.T) {
	m := diskReserveManager(t)
	sb := mustClaim(t, m, testKey)
	hibernateClaim(t, m, sb)

	m.pressure.checkDisk(t.Context(), m.view.Load())
	if _, err := claimAny(t.Context(), m, testKey, ClaimOptions{TTL: time.Hour}); !errors.Is(err, ErrQuota) {
		t.Errorf("claim under the reserve: %v, want ErrQuota", err)
	}
	if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); !errors.Is(err, ErrQuota) {
		t.Errorf("wake under the reserve: %v, want ErrQuota", err)
	}
	if _, g := m.Info(); !g.AtCapacity || g.AtCapacityReason != "disk below reserve" {
		t.Errorf("gauges %+v, want at capacity for the disk", g)
	}

	setDiskReserve(t, m, &config.DiskReserve{Free: "1K"})
	if err := m.Wake(t.Context(), sb.ID, Cred{Token: sb.Token}); err != nil {
		t.Errorf("wake above the reserve: %v", err)
	}
	if _, err := claimAny(t.Context(), m, testKey, ClaimOptions{TTL: time.Hour}); err != nil {
		t.Errorf("claim above the reserve: %v", err)
	}
}

func TestDiskUnderReserveAdvertisesNoWarm(t *testing.T) {
	m := diskReserveManager(t)
	p := m.pools[testKey]
	p.warm = append(p.warm, &types.Sandbox{VMName: "sbx-warm", Key: testKey, VsockSocket: "/vsock/warm"})
	if n := m.WarmCounts()[p.hash]; n != 1 {
		t.Fatalf("warm count %d above the reserve, want 1", n)
	}
	m.pressure.checkDisk(t.Context(), m.view.Load())
	if n, listed := m.WarmCounts()[p.hash]; listed {
		t.Errorf("warm count %d under the reserve, want the pool unlisted so peers route around the node", n)
	}
}

func TestDiskUnderReserveHoldsHibernatesAndCaptures(t *testing.T) {
	m := diskReserveManager(t)
	sb := mustClaim(t, m, testKey)
	cred := Cred{Token: sb.Token}
	m.pressure.checkDisk(t.Context(), m.view.Load())

	if err := m.Hibernate(t.Context(), sb.ID, cred); !errors.Is(err, ErrQuota) || !benignSweepErr(err) {
		t.Errorf("hibernate under the reserve: %v, want ErrQuota, which a sweep does not log as a failure", err)
	}
	if got, _ := m.Sandbox(sb.ID); got.Hibernated {
		t.Errorf("sandbox %s hibernated under the reserve", sb.ID)
	}
	if _, err := m.Checkpoint(t.Context(), sb.ID, cred, "", ""); !errors.Is(err, ErrQuota) {
		t.Errorf("checkpoint under the reserve: %v, want ErrQuota", err)
	}
	if _, _, err := m.Promote(t.Context(), sb.ID, cred, "kept", ""); !errors.Is(err, ErrQuota) {
		t.Errorf("promote under the reserve: %v, want ErrQuota", err)
	}

	setDiskReserve(t, m, &config.DiskReserve{Free: "1K"})
	if err := m.Hibernate(t.Context(), sb.ID, cred); err != nil {
		t.Errorf("hibernate above the reserve: %v", err)
	}
}

func TestAFailedStatfsKeepsTheDiskLowState(t *testing.T) {
	m := diskReserveManager(t)
	m.pressure.checkDisk(t.Context(), m.view.Load())
	setDiskReserve(t, m, &config.DiskReserve{Free: "1K", Dirs: []string{filepath.Join(m.dataDir, "missing")}})
	if _, err := claimAny(t.Context(), m, testKey, ClaimOptions{TTL: time.Hour}); !errors.Is(err, ErrQuota) {
		t.Errorf("claim after a failed statfs: %v, want ErrQuota while the disk was last seen low", err)
	}
}

func TestALowDirDoesNotHideALaterFailingStatfs(t *testing.T) {
	m := diskReserveManager(t)
	setDiskReserve(t, m, &config.DiskReserve{Free: "1000P", Dirs: []string{filepath.Join(m.dataDir, "missing")}})
	if !m.pressure.diskStatFailed.Load() {
		t.Fatal("a missing reserve dir did not record a failed statfs")
	}
	setDiskReserve(t, m, &config.DiskReserve{Free: "1000P", Dirs: []string{m.dataDir, filepath.Join(m.dataDir, "missing")}})
	if !m.pressure.diskStatFailed.Load() {
		t.Error("a low first dir cleared the failed statfs of the second")
	}
}

func setDiskReserve(t *testing.T, m *Manager, reserve *config.DiskReserve) {
	t.Helper()
	cfg := &config.Config{DataDir: m.dataDir, DiskReserve: reserve, Pools: []config.PoolSpec{{PoolKey: testKey}}}
	m.view.Store(newConfigView(cfg, testSecrets(t)))
	m.pressure.checkDisk(t.Context(), m.view.Load())
}

func diskReserveManager(t *testing.T) *Manager {
	t.Helper()
	cfg := &config.Config{DataDir: t.TempDir(), DiskReserve: &config.DiskReserve{Free: "1000P"}, Pools: []config.PoolSpec{{PoolKey: testKey}}}
	return mustManager(t, cfg, newFakeEngine())
}

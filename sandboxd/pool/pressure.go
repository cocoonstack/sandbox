package pool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/docker/go-units"
	"github.com/projecteru2/core/log"
	"golang.org/x/sys/unix"
)

const (
	diskLowReason   = "disk below reserve"
	memoryLowReason = "memory above limit"
)

type nodePressure struct {
	diskLow, diskStatFailed, memoryLow, memoryReadFailed atomic.Bool
	anonBytes                                            atomic.Int64
}

func (p *nodePressure) checkDisk(ctx context.Context, v *configView) {
	logger := log.WithFunc("pool.checkDisk")
	low, failed := false, false
	var lowDir string
	var lowFree int64
	for _, dir := range v.diskDirs {
		free, err := freeBytes(dir)
		if err != nil {
			if !p.diskStatFailed.Swap(true) {
				logger.Errorf(ctx, err, "statfs %s", dir)
			}
			failed = true
			continue
		}
		if free < v.diskReserve && !low {
			low, lowDir, lowFree = true, dir, free
		}
	}
	if !failed && p.diskStatFailed.Swap(false) {
		logger.Info(ctx, "statfs of the reserve dirs works again")
	}
	if failed && !low {
		return
	}
	switch was := p.diskLow.Swap(low); {
	case low && !was:
		logger.Warnf(ctx, "%s has %s free, reserve %s: refusing claims, wakes, snapshots and refills",
			lowDir, units.BytesSize(float64(lowFree)), units.BytesSize(float64(v.diskReserve)))
	case was && !low:
		logger.Info(ctx, "disk back above reserve: admitting claims, wakes, snapshots and refills")
	}
}

func (p *nodePressure) diskErr() error {
	if p.diskLow.Load() {
		return fmt.Errorf("%w: %s", ErrQuota, diskLowReason)
	}
	return nil
}

// Page cache and clean guest pages are reclaimable, so only anon and stall time show a squeezed node.
func (p *nodePressure) checkMemory(ctx context.Context, v *configView, proc string) {
	logger := log.WithFunc("pool.checkMemory")
	var anon int64
	var psi float64
	var anonErr, psiErr error
	if v.memoryAnon > 0 {
		anon, anonErr = readAnonBytes(proc)
	}
	if v.memoryPSI > 0 {
		psi, psiErr = readPSISomeAvg10(proc)
	}
	if anonErr == nil {
		p.anonBytes.Store(anon)
	}
	err := errors.Join(anonErr, psiErr)
	switch {
	case err != nil && !p.memoryReadFailed.Swap(true):
		logger.Error(ctx, err, "read memory signals")
	case err == nil && p.memoryReadFailed.Swap(false):
		logger.Info(ctx, "memory signals read again")
	}
	low := anon > v.memoryAnon || psi > v.memoryPSI
	switch was := p.memoryLow.Swap(low); {
	case low && !was:
		logger.Warnf(ctx, "anon %s limit %s, PSI some avg10 %.2f limit %.2f: refusing claims and refills",
			units.BytesSize(float64(anon)), units.BytesSize(float64(v.memoryAnon)), psi, v.memoryPSI)
	case was && !low:
		logger.Info(ctx, "memory back under limit: admitting claims and refills")
	}
}

func (p *nodePressure) memoryErr() error {
	if p.memoryLow.Load() {
		return errMemoryLow
	}
	return nil
}

func freeBytes(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail * uint64(st.Bsize)), nil //nolint:gosec // a mounted filesystem's free bytes fit int64
}

// readAnonBytes counts resident anon plus used swap, since anon pushed to swap still has to fit back; a swap-cached page is in both, so it counts once.
func readAnonBytes(proc string) (int64, error) {
	raw, err := os.ReadFile(filepath.Join(proc, "meminfo")) //nolint:gosec // a fixed proc file
	if err != nil {
		return 0, err
	}
	var kb [4]int64
	for i, field := range []string{"AnonPages:", "SwapTotal:", "SwapFree:", "SwapCached:"} {
		_, rest, _ := bytes.Cut(raw, []byte(field))
		if _, err := fmt.Sscan(string(rest), &kb[i]); err != nil {
			return 0, fmt.Errorf("parse %s %w", field, err)
		}
	}
	return (kb[0] + kb[1] - kb[2] - kb[3]) * units.KiB, nil
}

func readPSISomeAvg10(proc string) (float64, error) {
	raw, err := os.ReadFile(filepath.Join(proc, "pressure", "memory")) //nolint:gosec // a fixed proc file
	if err != nil {
		return 0, err
	}
	var avg10 float64
	if _, err := fmt.Sscanf(string(raw), "some avg10=%f", &avg10); err != nil {
		return 0, fmt.Errorf("parse memory pressure: %w", err)
	}
	return avg10, nil
}

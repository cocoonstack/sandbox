package engine

import (
	"cmp"
	"context"
	"fmt"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

const argSeries = "--series"

// CheckMigrateSupport rejects runtimes without live migration.
func (e *Engine) CheckMigrateSupport(ctx context.Context) error {
	if version, misses := e.missesFloor(ctx, migrateFloor); misses {
		return fmt.Errorf("live migration requires Cocoon >= %s; installed version is %s", migrateFloor, cmp.Or(version, "unavailable"))
	}
	return nil
}

// MigrateCapture captures one round of a VM's series; an empty series starts one, and final leaves the guest paused.
func (e *Engine) MigrateCapture(ctx context.Context, vmName, series string, final bool) (types.MigrateRound, error) {
	args := []string{"vm", "migrate", "capture", vmName}
	if series != "" {
		args = append(args, argSeries, series)
	}
	if final {
		args = append(args, "--final")
	}
	out, err := e.runDump(ctx, append(args, argOutput, formatJSON)...)
	if err != nil {
		return types.MigrateRound{}, err
	}
	return decodeJSON[types.MigrateRound](out, "migrate capture")
}

// MigrateReceive restores a transferred series into a VM whose guest stays paused until Start.
func (e *Engine) MigrateReceive(ctx context.Context, fromDir, name string, key types.PoolKey, cpuWeight int) (types.VMRecord, error) {
	restore := e.restoreArgs()
	if e.restoreMode == types.RestoreOnDemand {
		// Cocoon's hypervisor rejects ondemand for a series with deltas, so its default applies
		restore = nil
	}
	args := append([]string{"vm", "migrate", "receive", "--from-dir", fromDir}, e.cloneFlags(name, key, restore, cpuWeight)...)
	return e.runRecord(ctx, dumpTimeout, dumpTermGrace, args...)
}

// MigrateAbort ends a series and resumes the guest; a repeat or an old series does nothing.
func (e *Engine) MigrateAbort(ctx context.Context, vmName, series string) error {
	_, err := e.run(ctx, "vm", "migrate", "abort", argSeries, series, vmName)
	return err
}

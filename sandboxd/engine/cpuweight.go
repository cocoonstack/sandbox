package engine

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
)

const argCPUWeight = "--cpu-weight"

// CheckCPUWeightSupport rejects runtimes without vm cgroup.
func (e *Engine) CheckCPUWeightSupport(ctx context.Context) error {
	if version, misses := e.missesFloor(ctx, cpuWeightFloor); misses {
		return fmt.Errorf("cpu_weight requires Cocoon >= %s; installed version is %s", cpuWeightFloor, cmp.Or(version, "unavailable"))
	}
	return nil
}

// SetCPUWeight sets a VM's cgroup cpu.weight, at once when it runs and at its next launch when it is stopped; zero restores the default.
func (e *Engine) SetCPUWeight(ctx context.Context, name string, weight int) error {
	_, err := e.run(ctx, "vm", "cgroup", argCPUWeight, strconv.Itoa(weight), name)
	return err
}

func cpuWeightArgs(weight int) []string {
	if weight == 0 {
		return nil
	}
	return []string{argCPUWeight, strconv.Itoa(weight)}
}

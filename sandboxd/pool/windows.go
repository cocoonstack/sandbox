package pool

import (
	"context"
	"fmt"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func (m *Manager) isWindows(template string) bool {
	_, ok := m.windows[template]
	return ok
}

func (m *Manager) refuseWindows(template, what string) error {
	if !m.isWindows(template) {
		return nil
	}
	return fmt.Errorf("%w: template %q: %s", ErrWindowsUnsupported, template, what)
}

func (m *Manager) windowsSizeErr(key types.PoolKey) error {
	if key.Size.FitsWindows() || !m.isWindows(key.Template) {
		return nil
	}
	return m.refuseWindows(key.Template, fmt.Sprintf("size %q has less than the 4 GiB of memory a Windows guest needs", key.Size))
}

func (m *Manager) awaitDHCP(ctx context.Context, sb *types.Sandbox) {
	if !m.isWindows(sb.Key.Template) || m.out.Lane(sb.Key) != types.NetRouteDirect {
		return
	}
	if err := m.eng.WaitDHCP(ctx, sb.VsockSocket); err != nil && ctx.Err() == nil {
		log.WithFunc("pool.awaitDHCP").Warnf(ctx, "windows clone %s joins the pool without a DHCP address: %v", sb.VMName, err)
	}
}

func (m *Manager) resumeCutWakes(ctx context.Context, resumed []*types.Sandbox) {
	for _, sb := range resumed {
		if !m.isWindows(sb.Key.Template) {
			continue
		}
		if err := m.eng.Resume(ctx, sb.VsockSocket); err != nil {
			log.WithFunc("pool.resumeCutWakes").Warnf(ctx, "windows claim %s keeps the clock of its restore: %v", sb.ID, err)
		}
	}
}

func templateSet(templates []string) map[string]struct{} {
	set := make(map[string]struct{}, len(templates))
	for _, t := range templates {
		set[t] = struct{}{}
	}
	return set
}

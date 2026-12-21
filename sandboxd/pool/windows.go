package pool

import (
	"fmt"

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
	if key.Size.FitsWindows() {
		return nil
	}
	return m.refuseWindows(key.Template, fmt.Sprintf("size %q has less than the 4 GiB of memory a Windows guest needs", key.Size))
}

func templateSet(templates []string) map[string]struct{} {
	set := make(map[string]struct{}, len(templates))
	for _, t := range templates {
		set[t] = struct{}{}
	}
	return set
}

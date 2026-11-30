package pool

import "github.com/cocoonstack/sandbox/sandboxd/types"

func (m *Manager) heldErrLocked(sb *types.Sandbox) error {
	switch cur := m.claimed[sb.ID]; {
	case cur == nil:
		return ErrUnknownSandbox
	case cur != sb:
		return ErrReplaced
	}
	return nil
}

func (m *Manager) holdsLocked(sb *types.Sandbox) bool {
	return m.claimed[sb.ID] == sb
}

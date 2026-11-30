package pool

import (
	"context"
	"net"
	"sync"

	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/utils"
)

// DialPort opens a byte stream to a guest port after authorizing cred, waking a hibernated VM first; the operator credential never wakes and answers ErrPaused.
func (m *Manager) DialPort(ctx context.Context, id string, cred Cred, port uint16) (net.Conn, error) {
	if cred.Operator {
		return m.dialPassive(ctx, id, port)
	}
	return m.dialPort(ctx, id, cred, port, "port")
}

// DialPortAwake is DialPort that never wakes: a sandbox paused once its transition ends answers ErrPaused.
func (m *Manager) DialPortAwake(ctx context.Context, id string, cred Cred, port uint16) (net.Conn, error) {
	if cred.Operator {
		return m.dialPassive(ctx, id, port)
	}
	sb, ok := m.resolve(id, cred)
	if !ok {
		return nil, ErrUnknownSandbox
	}
	return m.dialRunning(ctx, sb, port, false)
}

// PreviewDial opens a preview request's guest connection; the caller verified the HMAC token.
func (m *Manager) PreviewDial(ctx context.Context, id string, port uint16) (net.Conn, error) {
	return m.dialPort(ctx, id, Cred{Operator: true}, port, "preview")
}

// AgentSocket resolves a claimed sandbox's vsock UDS without waking it.
func (m *Manager) AgentSocket(id string, cred Cred) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sb, ok := m.resolveLocked(id, cred)
	if !ok {
		return "", ErrUnknownSandbox
	}
	if sb.Replicated && m.isFenced() {
		return "", ErrLeaseLost
	}
	// No activity stamp: a control-plane poll must not keep an idle sandbox awake
	return sb.VsockSocket, nil
}

// dialPort holds the sandbox for the connection's lifetime, so an idle sweep cannot reap a live stream.
func (m *Manager) dialPort(ctx context.Context, id string, cred Cred, port uint16, op string) (net.Conn, error) {
	sb, ok := m.resolve(id, cred)
	if !ok {
		return nil, ErrUnknownSandbox
	}
	fenced, err := m.fenceWatch(sb)
	if err != nil {
		return nil, err
	}
	sb.Touch()
	m.recordAudit(ctx, id, auditFrame{Op: op, Port: port})
	sb.Hold()
	sock, err := m.wakeResolved(ctx, sb)
	if err != nil {
		sb.Unhold()
		return nil, err
	}
	conn, err := m.eng.DialGuestPort(ctx, sock, port)
	if err != nil {
		sb.Unhold()
		m.noteUnreachableDial(id, err)
		return nil, err
	}
	return newHeldConn(conn, fenced, sb.Unhold), nil
}

func (m *Manager) dialPassive(ctx context.Context, id string, port uint16) (net.Conn, error) {
	sb, ok := m.byID(id)
	if !ok {
		return nil, ErrUnknownSandbox
	}
	return m.dialRunning(ctx, sb, port, true)
}

func (m *Manager) dialRunning(ctx context.Context, sb *types.Sandbox, port uint16, passive bool) (net.Conn, error) {
	fenced, err := m.fenceWatch(sb)
	if err != nil {
		return nil, err
	}
	release := sb.Unhold
	if passive {
		if !sb.Transition.TryLock() {
			return nil, ErrPaused
		}
		m.mu.Lock()
		heldErr := m.heldErrLocked(sb)
		m.mu.Unlock()
		if heldErr != nil {
			sb.Transition.Unlock()
			return nil, heldErr
		}
		release = sb.UnholdIdle
	} else {
		if err = m.lockServing(sb); err != nil {
			return nil, err
		}
		if err = ctx.Err(); err != nil {
			sb.Transition.Unlock()
			return nil, err
		}
	}
	failed, paused, sock := sb.Failed != "", !runningShaped(sb), sb.VsockSocket
	if !paused {
		sb.Hold()
	}
	sb.Transition.Unlock()
	switch {
	case failed:
		return nil, ErrFailed
	case paused:
		return nil, ErrPaused
	}
	m.recordAudit(ctx, sb.ID, auditFrame{Op: "port", Port: port})
	conn, err := m.eng.DialGuestPort(ctx, sock, port)
	if err != nil {
		release()
		m.noteUnreachableDial(sb.ID, err)
		return nil, err
	}
	return newHeldConn(conn, fenced, release), nil
}

// heldConn keeps its sandbox held until the guest connection closes.
type heldConn struct {
	net.Conn
	release func()
}

func newHeldConn(conn net.Conn, fenced <-chan struct{}, release func()) *heldConn {
	stop := CloseOnFence(fenced, conn)
	return &heldConn{Conn: conn, release: sync.OnceFunc(func() { stop(); release() })}
}

func (c *heldConn) Close() error {
	c.release()
	return c.Conn.Close()
}

// CloseWrite forwards the half-close; net.Conn does not carry it, so embedding cannot promote one.
func (c *heldConn) CloseWrite() error {
	utils.CloseWrite(c.Conn)
	return nil
}

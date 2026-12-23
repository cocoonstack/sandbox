package engine

import (
	"context"
	"errors"
	"time"

	"github.com/projecteru2/core/log"
)

const (
	guestSettleTimeout = 30 * time.Second
	windowsSettle      = 35 * time.Second
	// dhcpLeaseScript gives up after 15 s; the rest covers PowerShell's own start.
	guestDHCPTimeout = 20 * time.Second
	dhcpLeaseScript  = `$sw = [Diagnostics.Stopwatch]::StartNew(); while (-not (Get-NetIPAddress -AddressFamily IPv4 -PrefixOrigin Dhcp -AddressState Preferred -ErrorAction SilentlyContinue)) { if ($sw.ElapsedMilliseconds -gt 15000) { exit 1 }; Start-Sleep -Milliseconds 200 }`
)

// Warmup runs argv in the guest so the golden snapshot carries what it touches.
func (e *Engine) Warmup(ctx context.Context, vsockSocket string, argv []string, windows bool) error {
	ctx, cancel := context.WithTimeout(ctx, cmdTimeout)
	defer cancel()
	_, err := e.silkdRun(ctx, vsockSocket, hostExec(windows, argv))
	return err
}

// SettleGuest waits until the guest's init has finished starting units, or for windowsSettle in a Windows guest; a degraded guest has finished too.
func (e *Engine) SettleGuest(ctx context.Context, vsockSocket string, windows bool) error {
	if windows {
		log.WithFunc("engine.SettleGuest").Infof(ctx, "wait %s for the Windows guest at %s to settle", windowsSettle, vsockSocket)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(windowsSettle):
			return nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, guestSettleTimeout)
	defer cancel()
	err := e.silkdExec(ctx, vsockSocket, "systemctl", "is-system-running", "--wait")
	if _, finished := errors.AsType[*guestExitError](err); finished {
		return nil
	}
	return err
}

// WaitDHCP returns once a Windows guest holds a DHCP address, and fails when dhcpLeaseScript gives up first.
func (e *Engine) WaitDHCP(ctx context.Context, vsockSocket string) error {
	ctx, cancel := context.WithTimeout(ctx, guestDHCPTimeout)
	defer cancel()
	_, err := e.silkdRun(ctx, vsockSocket, hostExec(true, []string{"powershell.exe", "-NoProfile", "-NonInteractive", "-Command", dhcpLeaseScript}))
	return err
}

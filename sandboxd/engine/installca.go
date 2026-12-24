package engine

import (
	"context"
	"fmt"
)

const (
	caCertGuestPath   = "/usr/local/share/ca-certificates/sandbox-egress.crt"
	caBundlePath      = "/etc/ssl/certs/ca-certificates.crt"
	caCertWindowsPath = `\run\sandbox-egress.crt`
)

// InstallCACert makes the guest trust the cluster root; Linux appends to the bundle, Windows adds it to the machine Root store.
func (e *Engine) InstallCACert(ctx context.Context, vsockSocket string, certPEM []byte, windows bool) error {
	ctx, cancel := context.WithTimeout(ctx, cmdTimeout)
	defer cancel()
	if windows {
		return e.installWindowsCACert(ctx, vsockSocket, certPEM)
	}
	if err := e.silkdWriteFile(ctx, vsockSocket, caCertGuestPath, 0o644, certPEM); err != nil {
		return fmt.Errorf("write ca cert: %w", err)
	}
	if err := e.silkdExec(ctx, vsockSocket, "sh", "-c", "cat "+caCertGuestPath+" >> "+caBundlePath+" && sync "+caCertGuestPath+" "+caBundlePath); err != nil {
		return fmt.Errorf("append ca cert to bundle: %w", err)
	}
	return nil
}

func (e *Engine) installWindowsCACert(ctx context.Context, vsockSocket string, certPEM []byte) error {
	if err := e.silkdWriteFile(ctx, vsockSocket, caCertWindowsPath, 0o644, certPEM); err != nil {
		return fmt.Errorf("write ca cert: %w", err)
	}
	if _, err := e.silkdRun(ctx, vsockSocket, hostExec(true, []string{"certutil.exe", "-addstore", "-f", "Root", caCertWindowsPath})); err != nil {
		return fmt.Errorf("add ca cert to the root store: %w", err)
	}
	return nil
}

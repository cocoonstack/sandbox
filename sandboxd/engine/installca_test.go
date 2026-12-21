package engine

import (
	"slices"
	"strings"
	"testing"
)

func TestInstallCACertWritesCertAndUpdates(t *testing.T) {
	fake, path := newFakeSilkd(t)
	if err := newTestEngine().InstallCACert(t.Context(), path, []byte("CERT-PEM"), false); err != nil {
		t.Fatalf("InstallCACert: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.writePath != caCertGuestPath {
		t.Errorf("cert path = %q, want %q", fake.writePath, caCertGuestPath)
	}
	if fake.writeMode != 0o644 {
		t.Errorf("cert mode = %o, want 644", fake.writeMode)
	}
	if string(fake.writeData) != "CERT-PEM" {
		t.Errorf("cert data = %q, want CERT-PEM", fake.writeData)
	}
	if len(fake.execArgv) < 3 || fake.execArgv[0] != "sh" {
		t.Fatalf("exec argv = %v, want an sh -c invocation", fake.execArgv)
	}
	cmd := fake.execArgv[len(fake.execArgv)-1]
	if !strings.Contains(cmd, caCertGuestPath) || !strings.Contains(cmd, caBundlePath) {
		t.Errorf("exec appends %q, want it to cat %s into %s", cmd, caCertGuestPath, caBundlePath)
	}
	if !strings.Contains(cmd, "&& sync "+caCertGuestPath+" "+caBundlePath) {
		t.Errorf("exec %q does not sync the cert and bundle, so a cold boot inside the writeback window loses them", cmd)
	}
	if fake.execEnv["PATH"] == "" {
		t.Error("exec env has no PATH; the guest command is run with an empty env")
	}
}

func TestInstallCACertNonzeroExitFails(t *testing.T) {
	fake, path := newFakeSilkd(t)
	fake.set(func(f *fakeSilkd) { f.execCode = 3 })
	err := newTestEngine().InstallCACert(t.Context(), path, []byte("x"), false)
	if err == nil || !strings.Contains(err.Error(), "exit code 3") {
		t.Errorf("got %v, want exit code 3 failure", err)
	}
}

func TestInstallCACertWriteErrorFrameFails(t *testing.T) {
	fake, path := newFakeSilkd(t)
	fake.set(func(f *fakeSilkd) { f.writeErr = "disk full" })
	err := newTestEngine().InstallCACert(t.Context(), path, []byte("x"), false)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Errorf("got %v, want fs_write error-frame failure", err)
	}
}

func TestInstallCACertOnWindowsAddsTheRootToTheMachineStore(t *testing.T) {
	fake, path := newFakeSilkd(t)
	if err := newTestEngine().InstallCACert(t.Context(), path, []byte("CERT-PEM"), true); err != nil {
		t.Fatalf("InstallCACert: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.writePath != `\run\sandbox-egress.crt` || string(fake.writeData) != "CERT-PEM" {
		t.Errorf("cert write = %q %q, want CERT-PEM at a backslash path", fake.writePath, fake.writeData)
	}
	if want := []string{"certutil.exe", "-addstore", "-f", "Root", `\run\sandbox-egress.crt`}; !slices.Equal(fake.execArgv, want) {
		t.Errorf("exec argv = %v, want %v", fake.execArgv, want)
	}
	if len(fake.execEnv) != 0 {
		t.Errorf("exec env = %v, want none: a Windows guest keeps its own PATH", fake.execEnv)
	}
}

func TestInstallCACertOnWindowsFailsOnCertutilExit(t *testing.T) {
	fake, path := newFakeSilkd(t)
	fake.set(func(f *fakeSilkd) { f.execCode = 1 })
	err := newTestEngine().InstallCACert(t.Context(), path, []byte("x"), true)
	if err == nil || !strings.Contains(err.Error(), "exit code 1") {
		t.Errorf("got %v, want certutil exit failure", err)
	}
}

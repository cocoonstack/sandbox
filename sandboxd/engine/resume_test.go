package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/protocol/wire"
)

func TestResumeSendsTheHostClockAndWaitsForDone(t *testing.T) {
	fake, path := newFakeSilkd(t)
	before := time.Now().UnixMilli()
	if err := newTestEngine().Resume(t.Context(), path); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	after := time.Now().UnixMilli()
	fake.mu.Lock()
	got := append([]uint64(nil), fake.resumes...)
	fake.mu.Unlock()
	if len(got) != 1 || int64(got[0]) < before || int64(got[0]) > after {
		t.Errorf("silkd saw resumes %v, want one stamped within [%d, %d]", got, before, after)
	}
}

func TestResumeFailsNamingTheOpOnAnErrorFrame(t *testing.T) {
	fake, path := newFakeSilkd(t)
	fake.set(func(f *fakeSilkd) { f.resumeKind = wire.KindUnimplemented })
	err := newTestEngine().Resume(t.Context(), path)
	if err == nil || !strings.Contains(err.Error(), "resume") || !strings.Contains(err.Error(), wire.KindUnimplemented) {
		t.Errorf("Resume on unimplemented: %v, want an error naming resume and unimplemented", err)
	}
}

func TestGuestOSReturnsWhatInfoNames(t *testing.T) {
	for _, tt := range []struct {
		name  string
		frame string
		want  string
	}{
		{"windows", `{"type":"info","version":"t","uptime_secs":0,"procs":0,"sessions":0,"os":"windows"}` + "\n", "windows"},
		{"linux", `{"type":"info","version":"t","uptime_secs":0,"procs":0,"sessions":0,"os":"linux"}` + "\n", "linux"},
		{"legacy", infoFrame, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := listenMuxer(t, "OK 2048\n", tt.frame)
			got, err := newTestEngine().GuestOS(t.Context(), path)
			if err != nil || got != tt.want {
				t.Errorf("GuestOS = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
	path := listenMuxer(t, "OK 2048\n", errFrame)
	if _, err := newTestEngine().GuestOS(t.Context(), path); err == nil {
		t.Error("GuestOS on an error frame: nil, want an error")
	}
}

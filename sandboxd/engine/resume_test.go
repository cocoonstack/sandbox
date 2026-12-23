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

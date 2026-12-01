package pool

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

var claimedCompare = regexp.MustCompile(`m\.claimed\[[^\]]+\] (?:==|!=) ([\w.]+)`)

func TestOnlyHeldGoComparesARecordWithTheClaimedOne(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read the package: %v", err)
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "held.go" {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for i, line := range strings.Split(string(src), "\n") {
			for _, match := range claimedCompare.FindAllStringSubmatch(line, -1) {
				if match[1] != "nil" {
					t.Errorf("%s:%d compares m.claimed with %s; use holdsLocked or heldErrLocked", name, i+1, match[1])
				}
			}
		}
	}
}

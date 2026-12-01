package store

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestExportFilesListsRegularFilesBySlashPath(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "sub", "deep"), 0o750); err != nil {
		t.Fatalf("setup: %v", err)
	}
	for _, rel := range []string{"a.bin", "sub/b.bin", "sub/deep/c.bin"} {
		if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(rel)), []byte(rel), 0o600); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}
	files, err := ExportFiles(root)
	var got []string
	for _, f := range files {
		if f.Path != filepath.Join(root, filepath.FromSlash(f.Rel)) || f.Size != int64(len(f.Rel)) {
			t.Errorf("entry %q: path %q size %d", f.Rel, f.Path, f.Size)
		}
		got = append(got, f.Rel)
	}
	if want := []string{"a.bin", "sub/b.bin", "sub/deep/c.bin"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("ExportFiles = %v, %v, want %v", got, err, want)
	}
}

func TestExportFilesRejectsNonRegularEntries(t *testing.T) {
	root := t.TempDir()
	if err := os.Symlink("/etc/passwd", filepath.Join(root, "link")); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if _, err := ExportFiles(root); err == nil {
		t.Error("ExportFiles accepted a symlink entry")
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if _, err := ExportFiles(file); err == nil {
		t.Error("ExportFiles accepted a file as the export root")
	}
}

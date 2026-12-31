package imap

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPruneAttachmentsRemovesOnlyOldMessageDirectories(t *testing.T) {
	dir := t.TempDir()
	key := strings.Repeat("a", 32)
	cutoff := time.Now().Add(-14 * 24 * time.Hour)
	old := cutoff.Add(-time.Hour)
	names := map[string]bool{ // name: expected to survive
		key + "-1-10":    false,
		key + "-1-11":    true, // fetched again recently
		"other-project":  true,
		key + "-1-notes": true,
	}
	for name := range names {
		file := filepath.Join(dir, name, "1", "report.pdf")
		if err := os.MkdirAll(filepath.Dir(file), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{file, filepath.Dir(file), filepath.Join(dir, name)} {
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.WriteFile(filepath.Join(dir, key+"-1-11", "1", "report.pdf"), []byte("y"), 0o640); err != nil {
		t.Fatal(err)
	}

	removed, err := (&Connector{attachmentDir: dir}).PruneAttachments(cutoff)
	if err != nil || removed != 1 {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
	for name, survives := range names {
		if _, err := os.Stat(filepath.Join(dir, name)); (err == nil) != survives {
			t.Errorf("%s: survives=%v err=%v", name, survives, err)
		}
	}
}

func TestPruneAttachmentsWithoutDirectory(t *testing.T) {
	connector := &Connector{attachmentDir: filepath.Join(t.TempDir(), "missing")}
	if removed, err := connector.PruneAttachments(time.Now()); removed != 0 || err != nil {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
}

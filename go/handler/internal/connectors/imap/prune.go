package imap

import (
	"errors"
	"io/fs"
	"os"
	"regexp"
	"time"
)

// messageDirectory matches only the per-message directories toEnvelope creates,
// so anything else in a shared attachment directory is left alone.
var messageDirectory = regexp.MustCompile(`^[0-9a-f]{32}-[0-9]+-[0-9]+$`)

// PruneAttachments deletes the attachments of messages last fetched before
// cutoff. The mailbox keeps the originals, so they can be retrieved again.
func (connector *Connector) PruneAttachments(cutoff time.Time) (int, error) {
	root, err := os.OpenRoot(connector.attachmentDir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return 0, err
	}
	removed := 0
	var failures error
	for _, entry := range entries {
		if !entry.IsDir() || !messageDirectory.MatchString(entry.Name()) {
			continue
		}
		recent, err := modifiedSince(root.FS(), entry.Name(), cutoff)
		if err == nil && !recent {
			if err = root.RemoveAll(entry.Name()); err == nil {
				removed++
			}
		}
		failures = errors.Join(failures, err)
	}
	return removed, failures
}

// modifiedSince reports whether anything under dir changed at or after cutoff.
// Fetching a message again rewrites its files but not their directory's time.
func modifiedSince(files fs.FS, dir string, cutoff time.Time) (bool, error) {
	recent := false
	err := fs.WalkDir(files, dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.ModTime().Before(cutoff) {
			recent = true
			return fs.SkipAll
		}
		return nil
	})
	return recent, err
}

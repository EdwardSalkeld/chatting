package personalinbox

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const maxLedgerPDFBytes = 10 * 1024 * 1024
const maxLedgerPDFs = 3

type pdfDownloader interface {
	DownloadPDF(context.Context, string, int64) ([]byte, error)
}

// ledgerPDFs keeps a bounded, retryable copy in the shared attachment area.
// A missing or unsupported PDF is reported to the worker as a review case.
func (service *Service) ledgerPDFs(ctx context.Context, message Message) ([]string, bool, error) {
	var paths []string
	incomplete := false
	candidates := 0
	root := filepath.Join(service.AttachmentRoot, "personal-inbox-ledger")
	downloader, ok := service.Mail.(pdfDownloader)
	for _, part := range message.Attachments {
		if !strings.EqualFold(part.Type, "application/pdf") && !strings.EqualFold(filepath.Ext(part.Name), ".pdf") {
			continue
		}
		candidates++
		if !ok || service.AttachmentRoot == "" || part.BlobID == "" || part.Size > maxLedgerPDFBytes || candidates > maxLedgerPDFs {
			incomplete = true
			continue
		}
		if err := os.MkdirAll(root, 0755); err != nil {
			return nil, false, err
		}
		if err := os.Chmod(root, 0755); err != nil {
			return nil, false, err
		}
		id := sha256.Sum256([]byte(service.Config.Account + "\x00" + message.ID + "\x00" + part.BlobID))
		name := filepath.Join(root, fmt.Sprintf("%x.pdf", id))
		if _, err := os.Stat(name); os.IsNotExist(err) {
			data, err := downloader.DownloadPDF(ctx, part.BlobID, maxLedgerPDFBytes)
			if err != nil {
				incomplete = true
				continue
			}
			tmp, err := os.CreateTemp(root, ".pdf-*")
			if err != nil {
				return nil, false, err
			}
			tmpName := tmp.Name()
			_, err = tmp.Write(data)
			if err == nil {
				err = tmp.Chmod(0644)
			}
			if closeErr := tmp.Close(); err == nil {
				err = closeErr
			}
			if err == nil {
				err = os.Rename(tmpName, name)
			}
			if err != nil {
				os.Remove(tmpName)
				return nil, false, err
			}
		} else if err != nil {
			return nil, false, err
		}
		if err := os.Chtimes(name, time.Now(), time.Now()); err != nil {
			return nil, false, err
		}
		paths = append(paths, name)
	}
	// Files are reproducible from JMAP while the message remains available.
	// Keep them long enough for queued work and retries, then remove stale files.
	if files, err := os.ReadDir(root); service.AttachmentRoot != "" && err == nil {
		for _, file := range files {
			if !strings.HasSuffix(file.Name(), ".pdf") && !strings.HasPrefix(file.Name(), ".pdf-") {
				continue
			}
			if info, err := file.Info(); err == nil && info.ModTime().Before(time.Now().Add(-7*24*time.Hour)) {
				_ = os.Remove(filepath.Join(root, file.Name()))
			}
		}
	}
	return paths, incomplete, nil
}

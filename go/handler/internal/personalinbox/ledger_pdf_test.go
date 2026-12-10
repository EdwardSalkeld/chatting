package personalinbox

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/jmap"
)

type pdfMail struct {
	*fakeMail
	downloads int
}

func (mail *pdfMail) DownloadPDF(_ context.Context, _ string, _ int64) ([]byte, error) {
	mail.downloads++
	return []byte("%PDF-1.4 sample"), nil
}

func TestLedgerPDFStagesAndReusesBoundedFiles(t *testing.T) {
	service, fake, _, _ := fixture(t)
	mail := &pdfMail{fakeMail: fake}
	service.Mail = mail
	service.AttachmentRoot = t.TempDir()
	message := Message{ID: "mail1", Attachments: []jmap.BodyPart{{Type: "application/pdf", BlobID: "blob1", Size: 100}}}
	paths, unavailable, err := service.ledgerPDFs(context.Background(), message)
	if err != nil || unavailable || len(paths) != 1 {
		t.Fatalf("paths=%v unavailable=%v error=%v", paths, unavailable, err)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil || string(data) != "%PDF-1.4 sample" {
		t.Fatalf("bad staged PDF: %v", err)
	}
	info, err := os.Stat(paths[0])
	if err != nil || info.Mode().Perm() != 0644 {
		t.Fatalf("worker cannot read staged PDF: %v", err)
	}
	again, unavailable, err := service.ledgerPDFs(context.Background(), message)
	if err != nil || unavailable || len(again) != 1 || again[0] != paths[0] || mail.downloads != 1 {
		t.Fatal("retry did not reuse the staged PDF")
	}
	message.Attachments[0].Size = maxLedgerPDFBytes + 1
	_, unavailable, err = service.ledgerPDFs(context.Background(), message)
	if err != nil || !unavailable {
		t.Fatal("oversized PDF was not sent for review")
	}
}

func TestLedgerPublishesPDFPathToWorker(t *testing.T) {
	service, fake, broker, _ := fixture(t)
	service.Mail = &pdfMail{fakeMail: fake}
	service.AttachmentRoot = t.TempDir()
	service.Config.LedgerURL = "https://ledger.example"
	message := Message{ID: "mail1", LedgerEligible: true, Mail: Mail{Incomplete: true}, Attachments: []jmap.BodyPart{{Type: "application/pdf", BlobID: "blob1", Size: 100}}}
	if err := service.Store.insertMessage(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	if err := service.publishLedger(context.Background()); err != nil {
		t.Fatal(err)
	}
	items := broker.queues[TasksQueue]
	if len(items) != 1 {
		t.Fatalf("unexpected task count: %d", len(items))
	}
	paths, ok := items[0].Payload["pdf_paths"].([]string)
	if !ok || len(paths) != 1 {
		t.Fatalf("missing PDF handoff: %+v", items[0].Payload)
	}
	if _, err := os.Stat(paths[0]); err != nil {
		t.Fatal(err)
	}
}

func TestLedgerCleansStalePDFsWithoutNewMessages(t *testing.T) {
	service, _, _, _ := fixture(t)
	service.AttachmentRoot = t.TempDir()
	service.Config.LedgerURL = "https://ledger.example"
	dir := filepath.Join(service.AttachmentRoot, "personal-inbox-ledger")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "old.pdf")
	if err := os.WriteFile(file, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-8 * 24 * time.Hour)
	if err := os.Chtimes(file, old, old); err != nil {
		t.Fatal(err)
	}
	if err := service.publishLedger(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatal("stale PDF was not removed")
	}
}

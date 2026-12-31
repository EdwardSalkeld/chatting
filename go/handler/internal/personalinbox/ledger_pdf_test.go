package personalinbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/jmap"
)

func TestLedgerAttachmentAPIStoresKnownMessage(t *testing.T) {
	service, fake, broker, _ := fixture(t)
	service.Mail = &pdfMail{fakeMail: fake}
	message := Message{ID: "invoice", LedgerEligible: true, Attachments: []jmap.BodyPart{{Type: "application/pdf", BlobID: "blob1", Size: 100}}}
	if err := service.Store.insertMessage(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	service.RegisterRoutes(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/personal-inbox/ledger-attachments", strings.NewReader(`{"message_id":"invoice"}`))
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	var result struct {
		Files []string `json:"files"`
	}
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &result) != nil || !reflect.DeepEqual(result.Files, []string{"bbmb://1"}) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if !reflect.DeepEqual(broker.files, []string{"%PDF-1.4 sample"}) {
		t.Fatalf("stored files = %q", broker.files)
	}
	unknown := httptest.NewRecorder()
	mux.ServeHTTP(unknown, httptest.NewRequest(http.MethodPost, "/api/personal-inbox/ledger-attachments", strings.NewReader(`{"message_id":"other"}`)))
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown status %d", unknown.Code)
	}
	unsafe := httptest.NewRecorder()
	mux.ServeHTTP(unsafe, httptest.NewRequest(http.MethodPost, "/api/personal-inbox/ledger-attachments", strings.NewReader(`{"message_id":"invoice","blob_id":"arbitrary"}`)))
	if unsafe.Code != http.StatusBadRequest {
		t.Fatalf("unsafe status %d", unsafe.Code)
	}
	service.Mail = fake // Cannot download PDFs.
	unavailable := httptest.NewRecorder()
	mux.ServeHTTP(unavailable, httptest.NewRequest(http.MethodPost, "/api/personal-inbox/ledger-attachments", strings.NewReader(`{"message_id":"invoice"}`)))
	if unavailable.Code != http.StatusServiceUnavailable {
		t.Fatalf("unavailable status %d", unavailable.Code)
	}
}

type pdfMail struct{ *fakeMail }

type failingPDFMail struct{ *fakeMail }

func (mail *failingPDFMail) DownloadPDF(context.Context, string, int64) ([]byte, error) {
	return nil, errors.New("private token or URL must never appear")
}

func TestLedgerAttachmentAPISanitizesDownloadError(t *testing.T) {
	service, fake, _, _ := fixture(t)
	service.Mail = &failingPDFMail{fakeMail: fake}
	message := Message{ID: "invoice", LedgerEligible: true, Attachments: []jmap.BodyPart{{Type: "application/pdf", BlobID: "blob1", Size: 100}}}
	if err := service.Store.insertMessage(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	service.RegisterRoutes(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/api/personal-inbox/ledger-attachments", strings.NewReader(`{"message_id":"invoice"}`)))
	if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), "mail_download_failed") || strings.Contains(response.Body.String(), "private") {
		t.Fatalf("unsafe or missing error: status=%d body=%s", response.Code, response.Body.String())
	}
}

func (mail *pdfMail) DownloadPDF(_ context.Context, _ string, _ int64) ([]byte, error) {
	return []byte("%PDF-1.4 sample"), nil
}

func TestLedgerPDFsAreBounded(t *testing.T) {
	service, fake, broker, _ := fixture(t)
	service.Mail = &pdfMail{fakeMail: fake}
	pdf := jmap.BodyPart{Type: "application/pdf", BlobID: "blob1", Size: 100}
	large := pdf
	large.Size = maxLedgerPDFBytes + 1
	for _, test := range []struct {
		name        string
		attachments []jmap.BodyPart
		files       int
		unavailable bool
	}{
		{"one", []jmap.BodyPart{pdf}, 1, false},
		{"oversized", []jmap.BodyPart{large}, 0, true},
		{"too many", []jmap.BodyPart{pdf, pdf, pdf, pdf}, maxLedgerPDFs, true},
	} {
		files, unavailable, err := service.ledgerPDFs(context.Background(), Message{ID: "mail1", Attachments: test.attachments})
		if err != nil || unavailable != test.unavailable || len(files) != test.files {
			t.Errorf("%s: files=%v unavailable=%v error=%v", test.name, files, unavailable, err)
		}
	}
	broker.failPublish = true
	if _, _, err := service.ledgerPDFs(context.Background(), Message{ID: "mail1", Attachments: []jmap.BodyPart{pdf}}); err == nil {
		t.Fatal("storage failure was not reported")
	}
}

func TestLedgerPublishesPDFToWorker(t *testing.T) {
	service, fake, broker, _ := fixture(t)
	service.Mail = &pdfMail{fakeMail: fake}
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
	if !reflect.DeepEqual(items[0].Payload["pdf_files"], []string{"bbmb://1"}) {
		t.Fatalf("missing PDF handoff: %+v", items[0].Payload)
	}
}

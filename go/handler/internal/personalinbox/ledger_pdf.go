package personalinbox

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/jmap"
)

const maxLedgerPDFBytes = 10 * 1024 * 1024
const maxLedgerPDFs = 3

type pdfDownloader interface {
	DownloadPDF(context.Context, string, int64) ([]byte, error)
}

// ledgerPDFs stores a bounded set of PDFs in the broker and returns their URIs.
// A missing or unsupported PDF is reported to the worker as a review case.
func (service *Service) ledgerPDFs(ctx context.Context, message Message) ([]string, bool, error) {
	files, incomplete, _, err := service.ledgerPDFsDetailed(ctx, message)
	return files, incomplete, err
}

// ledgerPDFsDetailed reports only fixed, non-sensitive diagnostic categories.
func (service *Service) ledgerPDFsDetailed(ctx context.Context, message Message) ([]string, bool, string, error) {
	var files []string
	incomplete := false
	reason := ""
	candidates := 0
	downloader, ok := service.Mail.(pdfDownloader)
	for _, part := range message.Attachments {
		if !strings.EqualFold(part.Type, "application/pdf") && !strings.EqualFold(filepath.Ext(part.Name), ".pdf") {
			continue
		}
		candidates++
		if !ok || part.BlobID == "" || part.Size > maxLedgerPDFBytes || candidates > maxLedgerPDFs {
			incomplete = true
			reason = "attachment_unavailable_or_limit"
			continue
		}
		data, err := downloader.DownloadPDF(ctx, part.BlobID, maxLedgerPDFBytes)
		if err != nil {
			incomplete = true
			var endpoint *jmap.DownloadEndpointError
			if errors.As(err, &endpoint) {
				switch endpoint.Reason {
				case "missing_download_url", "malformed_download_url", "unsafe_download_url", "unknown_download_template", "untrusted_download_host":
					reason = endpoint.Reason
				default:
					reason = "invalid_download_endpoint"
				}
				continue
			}
			var status *jmap.AttachmentStatusError
			if errors.As(err, &status) && status.Status >= 100 && status.Status <= 599 {
				reason = fmt.Sprintf("download_http_%d", status.Status)
				continue
			}
			switch err.Error() {
			case "invalid JMAP download endpoint":
				reason = "invalid_download_endpoint"
			case "attachment download rejected":
				reason = "download_rejected"
			case "attachment download failed":
				reason = "download_connection_failed"
			case "invalid or oversized PDF":
				reason = "invalid_or_oversized_pdf"
			default:
				reason = "mail_download_failed"
			}
			continue
		}
		uri, err := service.Broker.PutFile(ctx, data)
		if err != nil {
			return nil, false, "", err
		}
		files = append(files, uri)
	}
	return files, incomplete, reason, nil
}

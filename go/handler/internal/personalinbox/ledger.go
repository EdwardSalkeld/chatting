package personalinbox

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

var ledgerAmount = regexp.MustCompile(`^\d{1,14}(\.\d{1,4})?$`)
var ledgerCurrency = regexp.MustCompile(`^[A-Z]{3}$`)
var ledgerDigits = regexp.MustCompile(`[0-9]`)
var ledgerReference = regexp.MustCompile(`^[A-Za-z0-9_-]{4,80}$`)

type ledgerFields struct {
	Merchant    string `json:"merchant,omitempty"`
	Description string `json:"description,omitempty"`
	Amount      string `json:"amount,omitempty"`
	Currency    string `json:"currency,omitempty"`
	Date        string `json:"date,omitempty"`
	Category    string `json:"category,omitempty"`
	Card        string `json:"card,omitempty"`
	Status      string `json:"status,omitempty"`
	Kind        string `json:"kind,omitempty"`
	NeedsReview bool   `json:"needs_review"`
	SourceURL   string `json:"source_url,omitempty"`
}

func (f ledgerFields) valid() bool {
	cardDigits := 0
	for _, r := range f.Card {
		if unicode.IsDigit(r) {
			cardDigits++
		}
	}
	if len(f.Merchant) > 200 || len(f.Description) > 500 || len(f.Category) > 100 || len(f.Card) > 100 || cardDigits > 4 {
		return false
	}
	if strings.ContainsAny(f.Merchant+f.Description+f.Category+f.Card, "\r\n\x00") {
		return false
	}
	if f.Amount != "" && !ledgerAmount.MatchString(f.Amount) {
		return false
	}
	if f.Currency != "" && !ledgerCurrency.MatchString(f.Currency) {
		return false
	}
	if f.Date != "" {
		if _, err := time.Parse("2006-01-02", f.Date); err != nil {
			return false
		}
	}
	switch f.Status {
	case "", "unknown", "expected", "ordered", "paid", "cancelled", "refunded", "failed":
	default:
		return false
	}
	switch f.Kind {
	case "", "payment", "refund", "commitment":
	default:
		return false
	}
	return f.NeedsReview && f.SourceURL == ""
}

func (service *Service) publishLedger(ctx context.Context) error {
	if service.Config.LedgerURL == "" {
		return nil
	}
	// Clean up old staging files even on cycles with no new messages.
	if _, _, err := service.ledgerPDFs(ctx, Message{}); err != nil {
		return fmt.Errorf("ledger attachment cleanup failed")
	}
	messages, err := service.Store.messages(ctx, "json_extract(data,'$.ledger_eligible')=1 AND COALESCE(json_extract(data,'$.ledger_done'),0)=0 AND COALESCE(json_extract(data,'$.ledger_published'),0)=0")
	if err != nil {
		return err
	}
	for _, m := range messages {
		payload := map[string]any{"kind": "personal_inbox.ledger_extract.v1", "message_id": m.ID, "work_item_id": "personal-inbox:" + service.Config.Account, "mail": m.Mail}
		paths, incomplete, err := service.ledgerPDFs(ctx, m)
		if err != nil {
			return fmt.Errorf("ledger attachment preparation failed")
		}
		if len(paths) > 0 {
			payload["pdf_paths"] = paths
		}
		if incomplete {
			payload["pdf_unavailable"] = true
		}
		if _, err := service.Broker.PublishJSON(ctx, TasksQueue, payload); err != nil {
			return fmt.Errorf("ledger extraction publish failed")
		}
		m.LedgerPublished = service.Now().Unix()
		if err := service.Store.saveMessage(ctx, m, nil); err != nil {
			return err
		}
	}
	var stuck int
	if err := service.Store.db.QueryRowContext(ctx, `SELECT count(*) FROM inbox_messages WHERE json_extract(data,'$.ledger_eligible')=1 AND COALESCE(json_extract(data,'$.ledger_done'),0)=0 AND json_extract(data,'$.ledger_published') BETWEEN 1 AND ?`, service.Now().Unix()-StuckSeconds).Scan(&stuck); err != nil {
		return err
	}
	if stuck > 0 {
		return fmt.Errorf("%d ledger extractions have not completed", stuck)
	}
	return nil
}

func (service *Service) ledgerResult(ctx context.Context, raw []byte) (bool, error) {
	var result struct {
		Kind             string          `json:"kind"`
		MessageID        string          `json:"message_id"`
		Relevant         *bool           `json:"relevant"`
		OrderReference   string          `json:"order_reference"`
		AttachmentReview bool            `json:"attachment_review"`
		LedgerReview     bool            `json:"ledger_review"`
		Fields           json.RawMessage `json:"fields"`
	}
	if strictJSON(raw, &result) != nil {
		return true, nil
	}
	if result.Relevant == nil || result.Fields == nil {
		return true, nil
	}
	if result.LedgerReview && *result.Relevant {
		return true, nil
	}
	messages, err := service.Store.messages(ctx, "id=?", result.MessageID)
	if err != nil {
		return false, err
	}
	if len(messages) != 1 || !messages[0].LedgerEligible {
		return true, nil
	}
	m := messages[0]
	if m.LedgerDone {
		return false, nil
	}
	var effects []Effect
	if result.LedgerReview {
		if service.Config.LedgerTarget == "" {
			return false, fmt.Errorf("ledger review destination unavailable")
		}
		status := "pending"
		if service.Config.DryRun {
			status = "preview"
		}
		effects = append(effects, Effect{ID: m.ID + ":ledger-review", MessageID: m.ID, Kind: "telegram", Target: service.Config.LedgerTarget, Body: "Spend ledger: automatic extraction failed after 3 attempts; please review this email\n" + service.link(m, ""), Status: status})
	}
	if *result.Relevant {
		var fields ledgerFields
		if strictJSON(result.Fields, &fields) != nil || !fields.valid() {
			return true, nil
		}
		// A free booking is not spend. Complete the extraction without creating
		// an effect, even if the model classified it as relevant.
		if fields.Amount != "" && strings.Trim(fields.Amount, "0.") == "" {
			m.LedgerDone = true
			return false, service.Store.saveMessage(ctx, m, nil)
		}
		fields.SourceURL = service.link(m, "")
		id := sha256.Sum256([]byte(service.Config.Account + "\x00" + m.ID))
		payload := map[string]any{"event_id": fmt.Sprintf("mail:%x", id), "fields": fields}
		refKey := ""
		if fields.Merchant != "" && (fields.Kind == "" || fields.Kind == "payment") && fields.Status != "expected" && ledgerReference.MatchString(result.OrderReference) && ledgerDigits.MatchString(result.OrderReference) && referenceAppears(result.OrderReference, m.Mail.Subject+"\n"+m.Mail.Body) {
			ref := sha256.Sum256([]byte(service.Config.Account + "\x00" + strings.ToLower(strings.TrimSpace(fields.Merchant)) + "\x00" + strings.ToLower(result.OrderReference)))
			refKey = fmt.Sprintf("%x", ref)
		}
		// Legacy worker results may still contain these fields during rollout.
		// They are no longer part of the ledger contract.
		fields.Status = ""
		fields.Kind = ""
		payload["fields"] = fields
		body, err := json.Marshal(payload)
		if err != nil {
			return false, err
		}
		status := "pending"
		if service.Config.DryRun {
			status = "preview"
		}
		target := m.LedgerEndpoint
		if target == "" {
			target = service.Config.LedgerURL
		}
		if target == "" {
			return false, fmt.Errorf("ledger destination unavailable")
		}
		effects = append(effects, Effect{ID: m.ID + ":ledger", MessageID: m.ID, Kind: "ledger", Target: target, Body: string(body), Status: status, LedgerRef: refKey, LedgerPrepare: refKey != ""})
	}
	if result.AttachmentReview && m.Mail.Incomplete && service.Config.LedgerTarget != "" {
		status := "pending"
		if service.Config.DryRun {
			status = "preview"
		}
		effects = append(effects, Effect{ID: m.ID + ":ledger-attachment-review", MessageID: m.ID, Kind: "telegram", Target: service.Config.LedgerTarget, Body: "Spend ledger: invoice or receipt in an attachment needs review\n" + service.link(m, ""), Status: status})
	}
	m.LedgerDone = true
	return false, service.Store.saveMessage(ctx, m, effects)
}

func referenceAppears(ref, text string) bool {
	pattern := `(?i)(^|[^a-z0-9_-])` + regexp.QuoteMeta(ref) + `($|[^a-z0-9_-])`
	return regexp.MustCompile(pattern).MatchString(text)
}

// Resolve an order reference only before the first attempt. Persisting the
// resolved payload with inflight state makes every retry byte-for-byte stable.
func (store *Store) prepareLedger(ctx context.Context, effect *Effect) error {
	if !effect.LedgerPrepare {
		return nil
	}
	effect.LedgerPrepare = false
	var entryID int64
	err := store.db.QueryRowContext(ctx, "SELECT entry_id FROM inbox_ledger_refs WHERE id=?", effect.LedgerRef).Scan(&entryID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if entryID <= 0 {
		return nil
	}
	var current struct {
		Fields ledgerFields `json:"fields"`
	}
	if err := json.Unmarshal([]byte(effect.Body), &current); err != nil {
		return err
	}
	prior, err := store.effects(ctx, "json_extract(data,'$.ledger_ref')=? AND json_extract(data,'$.status')='done'", effect.LedgerRef)
	if err != nil {
		return err
	}
	for _, existing := range prior {
		var saved struct {
			Fields ledgerFields `json:"fields"`
		}
		if existing.Receipt != strconv.FormatInt(entryID, 10) || json.Unmarshal([]byte(existing.Body), &saved) != nil {
			continue
		}
		a, aOK := new(big.Rat).SetString(current.Fields.Amount)
		b, bOK := new(big.Rat).SetString(saved.Fields.Amount)
		if !aOK || !bOK || a.Cmp(b) != 0 || current.Fields.Currency == "" || current.Fields.Currency != saved.Fields.Currency {
			continue
		}
		var body map[string]any
		if err := json.Unmarshal([]byte(effect.Body), &body); err != nil {
			return err
		}
		body["entry_id"] = entryID
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		effect.Body = string(encoded)
		return nil
	}
	return nil
}

// Commit the accepted receipt and its notification together, so a crash after
// the ledger accepts an event cannot silently lose the user's Telegram log.
// A non-zero investigateAt records possible duplicates as candidates for an
// agent in the same transaction, instead of pointing them out in the log.
func (store *Store) saveLedgerReceipt(ctx context.Context, effect Effect, target string, investigateAt int64) error {
	var payload struct {
		Fields ledgerFields `json:"fields"`
	}
	if err := json.Unmarshal([]byte(effect.Body), &payload); err != nil {
		return err
	}
	fields := payload.Fields
	body := "Sent to spend ledger"
	if effect.Status != "done" {
		body = "The spend ledger refused this expense, so it was not recorded"
	}
	if fields.Merchant != "" {
		body += "\nMerchant: " + fields.Merchant
	}
	if fields.Description != "" {
		body += "\nFor: " + fields.Description
	}
	if fields.Amount != "" {
		body += "\nAmount: " + fields.Amount + " " + fields.Currency
	}
	if fields.Date != "" {
		body += "\nDate: " + fields.Date
	}
	if fields.Category != "" {
		body += "\nCategory: " + fields.Category
	}
	if fields.Card != "" {
		body += "\nCard: " + fields.Card
	}
	if fields.SourceURL != "" {
		body += "\n" + fields.SourceURL
	}
	if effect.Status == "done" && effect.Target != "" {
		body += "\n" + ledgerEntryURL(effect.Target, effect.Receipt)
	}
	candidates := []Candidate{}
	if effect.Status == "done" && fields.Merchant != "" && fields.Date != "" {
		day, dayErr := time.Parse("2006-01-02", fields.Date)
		if dayErr == nil {
			previous, err := store.allEffects(ctx, "json_extract(data,'$.kind')='ledger' AND json_extract(data,'$.status')='done'")
			if err != nil {
				return err
			}
			shown := 0
			for _, other := range previous {
				if other.ID == effect.ID || other.Receipt == effect.Receipt {
					continue
				}
				var candidate struct {
					Fields ledgerFields `json:"fields"`
				}
				if json.Unmarshal([]byte(other.Body), &candidate) != nil || !strings.EqualFold(strings.TrimSpace(fields.Merchant), strings.TrimSpace(candidate.Fields.Merchant)) {
					continue
				}
				otherDay, err := time.Parse("2006-01-02", candidate.Fields.Date)
				if err != nil || day.Sub(otherDay) > 7*24*time.Hour || otherDay.Sub(day) > 7*24*time.Hour {
					continue
				}
				if investigateAt > 0 {
					entry, entryErr := strconv.ParseInt(effect.Receipt, 10, 64)
					otherEntry, otherErr := strconv.ParseInt(other.Receipt, 10, 64)
					if entryErr != nil || otherErr != nil {
						continue
					}
					candidates = append(candidates, Candidate{ID: candidateID(entry, otherEntry), EntryIDs: [2]int64{min(entry, otherEntry), max(entry, otherEntry)},
						MessageID: effect.MessageID, Created: investigateAt, Changed: investigateAt, Status: candidatePending})
					continue
				}
				if shown == 0 {
					body += "\nPossible duplicate; check before merging:"
				}
				body += "\n" + candidate.Fields.Date + " " + candidate.Fields.Amount + " " + candidate.Fields.Currency + "\n" + candidate.Fields.SourceURL
				shown++
				if shown == 3 {
					break
				}
			}
		}
	}
	notice := Effect{ID: effect.MessageID + ":ledger-telegram", MessageID: effect.MessageID, Kind: "telegram", Target: target, Body: body, Status: "pending"}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := saveJSON(ctx, tx, "inbox_effects", effect.ID, effect); err != nil {
		return err
	}
	if err := saveJSON(ctx, tx, "inbox_effects", notice.ID, notice); err != nil {
		return err
	}
	for _, candidate := range candidates {
		encoded, err := json.Marshal(candidate)
		if err != nil {
			return err
		}
		// Each pair is raised once, whatever was decided about it.
		if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO inbox_ledger_candidates (id,data) VALUES (?,?)", candidate.ID, string(encoded)); err != nil {
			return err
		}
	}
	if effect.LedgerRef != "" && effect.Status == "done" {
		entryID, err := strconv.ParseInt(effect.Receipt, 10, 64)
		if err != nil || entryID <= 0 {
			return fmt.Errorf("invalid ledger receipt")
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO inbox_ledger_refs(id,entry_id) VALUES (?,?) ON CONFLICT(id) DO UPDATE SET entry_id=CASE WHEN entry_id=excluded.entry_id THEN entry_id ELSE -1 END`, effect.LedgerRef, entryID)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

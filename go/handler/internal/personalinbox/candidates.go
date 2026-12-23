package personalinbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Possible duplicate spend entries become candidates. An agent reads the
// evidence and decides; the handler checks the decision and changes the
// ledger. The agent never holds a ledger credential and can only affect the
// two entries it was asked about.

const (
	candidatePending    = "pending"    // waiting to be checked and queued
	candidateReady      = "ready"      // waiting for the ingress loop to queue it
	candidateDispatched = "dispatched" // queued; no decision yet
	candidateApplying   = "applying"   // decided; ledger change not confirmed
	candidateBlocked    = "blocked"    // reported to the owner; still decidable
	candidateResolved   = "resolved"
)

const candidateAttempts = 3

// Long enough for a queue paused by quota to catch up. A second task for the
// same candidate is harmless because it reads the current state first.
const candidateTimeout = 24 * time.Hour

const candidateUnresolved = "json_extract(data,'$.status')<>'resolved'"

type Candidate struct {
	ID        string        `json:"id"`
	EntryIDs  [2]int64      `json:"entry_ids"`
	MessageID string        `json:"message_id"`
	Created   int64         `json:"created"`
	Status    string        `json:"status"`
	Changed   int64         `json:"changed"`
	Attempt   int           `json:"attempt"`
	Outcome   string        `json:"outcome,omitempty"`
	Reason    string        `json:"reason,omitempty"`
	Note      string        `json:"note,omitempty"`
	Decision  string        `json:"decision,omitempty"` // digest of the accepted decision
	Change    *LedgerChange `json:"change,omitempty"`
	Notice    string        `json:"notice,omitempty"`
}

// LedgerChange is frozen before it is sent, so every retry is identical and
// the ledger can recognise it by its operation id.
type LedgerChange struct {
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body"`
}

type LedgerEntry struct {
	ID          int64   `json:"id"`
	Version     int64   `json:"version"`
	Merchant    *string `json:"merchant"`
	Description *string `json:"description"`
	Amount      *string `json:"amount"`
	Currency    *string `json:"currency"`
	Date        *string `json:"date"`
	Category    *string `json:"category"`
	Card        *string `json:"card"`
	VoidedAt    *string `json:"voided_at"`
	// Fields a person corrected by hand.
	LockedFields []string `json:"locked_fields"`
	Evidence     []struct {
		EventID   string  `json:"event_id"`
		SourceURL *string `json:"source_url"`
	} `json:"evidence"`
	URL string `json:"url"`
}

// LedgerReviewer reads and corrects existing ledger entries.
type LedgerReviewer interface {
	// Entry follows merges, so the result may have a different id.
	Entry(ctx context.Context, id int64) (LedgerEntry, error)
	Apply(ctx context.Context, change LedgerChange) error
}

var errLedgerEntryMissing = errors.New("ledger entry missing")

type LedgerClient struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

func ledgerEntryURL(base string, id string) string {
	return strings.TrimRight(base, "/") + "/?entry=" + id
}

func (client *LedgerClient) do(ctx context.Context, method, path string, body []byte, result any) error {
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(client.BaseURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+client.Token)
	if method != http.MethodGet {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.HTTP.Do(request)
	if err != nil {
		return errors.New("ledger connection failed")
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1024*1024))
	switch response.StatusCode {
	case http.StatusOK:
		if err != nil || json.Unmarshal(raw, result) != nil {
			return errors.New("ledger response invalid")
		}
		return nil
	case http.StatusNotFound:
		return errLedgerEntryMissing
	case http.StatusBadRequest, http.StatusConflict, http.StatusUnprocessableEntity:
		var problem struct {
			Detail json.RawMessage `json:"detail"`
		}
		_ = json.Unmarshal(raw, &problem)
		return fmt.Errorf("%w: %s", errLedgerRejected, limitRunes(string(problem.Detail), 500))
	default:
		return fmt.Errorf("ledger unavailable (%d)", response.StatusCode)
	}
}

func (client *LedgerClient) Entry(ctx context.Context, id int64) (LedgerEntry, error) {
	var entry LedgerEntry
	if err := client.do(ctx, http.MethodGet, fmt.Sprintf("/api/entries/%d", id), nil, &entry); err != nil {
		return entry, err
	}
	// An older ledger has no versions, so its changes could not be made safely.
	if entry.ID <= 0 || entry.Version <= 0 {
		return entry, errors.New("ledger entry invalid or ledger too old")
	}
	entry.URL = ledgerEntryURL(client.BaseURL, strconv.FormatInt(entry.ID, 10))
	return entry, nil
}

func (client *LedgerClient) Apply(ctx context.Context, change LedgerChange) error {
	var ignored json.RawMessage
	return client.do(ctx, change.Method, change.Path, change.Body, &ignored)
}

func candidateID(a, b int64) string { return fmt.Sprintf("%d-%d", min(a, b), max(a, b)) }

func (store *Store) candidates(ctx context.Context, predicate string, args ...any) ([]Candidate, error) {
	rows, err := store.db.QueryContext(ctx, "SELECT data FROM inbox_ledger_candidates WHERE "+predicate+" ORDER BY json_extract(data,'$.created'), id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Candidate{}
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var value Candidate
		if err := json.Unmarshal([]byte(raw), &value); err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

// saveCandidate commits a candidate with any message about it, so a crash
// cannot record an outcome without reporting it.
func (store *Store) saveCandidate(ctx context.Context, candidate Candidate, notice *Effect) error {
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := saveJSON(ctx, tx, "inbox_ledger_candidates", candidate.ID, candidate); err != nil {
		return err
	}
	if notice != nil {
		if err := saveJSON(ctx, tx, "inbox_effects", notice.ID, *notice); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (service *Service) setCandidate(ctx context.Context, candidate Candidate, status string, notice string) error {
	candidate.Status = status
	candidate.Changed = service.Now().Unix()
	var effect *Effect
	if notice != "" {
		digest := sha256.Sum256([]byte(candidate.Decision + "\x00" + notice))
		effect = &Effect{ID: fmt.Sprintf("ledger-candidate:%s:%x", candidate.ID, digest[:8]), MessageID: candidate.MessageID,
			Kind: "telegram", Target: service.Config.LedgerTarget, Body: limitRunes(notice, 3500), Status: "pending"}
	}
	return service.Store.saveCandidate(ctx, candidate, effect)
}

// retryCandidate sends a candidate round again, or reports it once it has had
// its attempts. It stays open to a decision either way.
func (service *Service) retryCandidate(ctx context.Context, candidate Candidate, note string) error {
	candidate.Note, candidate.Change, candidate.Notice, candidate.Decision = note, nil, "", ""
	if candidate.Attempt < candidateAttempts {
		return service.setCandidate(ctx, candidate, candidatePending, "")
	}
	candidate.Outcome, candidate.Reason = "blocked", note
	return service.setCandidate(ctx, candidate, candidateBlocked, fmt.Sprintf(
		"Spend ledger: could not settle a possible duplicate after %d attempts\nProblem: %s\n%s\n%s", candidateAttempts, note,
		ledgerEntryURL(service.Config.LedgerURL, strconv.FormatInt(candidate.EntryIDs[0], 10)),
		ledgerEntryURL(service.Config.LedgerURL, strconv.FormatInt(candidate.EntryIDs[1], 10))))
}

// candidateEntries reads both entries as they are now. A non-empty reason means
// there is nothing left to decide.
func (service *Service) candidateEntries(ctx context.Context, candidate Candidate) (entries []LedgerEntry, settled string, err error) {
	for _, id := range candidate.EntryIDs {
		entry, err := service.Ledger.Entry(ctx, id)
		if errors.Is(err, errLedgerEntryMissing) {
			return nil, fmt.Sprintf("entry %d no longer exists", id), nil
		}
		if err != nil {
			return nil, "", err
		}
		if entry.VoidedAt != nil {
			settled = fmt.Sprintf("entry %d is voided", entry.ID)
		}
		entries = append(entries, entry)
	}
	if entries[0].ID == entries[1].ID {
		return entries, "the entries are already merged", nil
	}
	if settled != "" {
		return entries, settled, nil
	}
	// Once one side has been merged elsewhere, this pair may be the same
	// question as another candidate.
	if current := candidateID(entries[0].ID, entries[1].ID); current != candidate.ID {
		others, err := service.Store.candidates(ctx, "id=?", current)
		if err != nil {
			return nil, "", err
		}
		if len(others) > 0 {
			return entries, "covered by candidate " + current, nil
		}
	}
	return entries, "", nil
}

func (service *Service) supersede(ctx context.Context, candidate Candidate, reason string) error {
	candidate.Outcome, candidate.Reason = "superseded", reason
	return service.setCandidate(ctx, candidate, candidateResolved, "")
}

func (service *Service) investigates() bool {
	return service.Ledger != nil && !service.Config.DryRun
}

// advanceCandidates is a cycle step: it readies new candidates, finishes
// interrupted ledger changes and retries investigations that went quiet.
func (service *Service) advanceCandidates(ctx context.Context) error {
	if !service.investigates() {
		return nil
	}
	candidates, err := service.Store.candidates(ctx, "json_extract(data,'$.status') IN ('pending','applying','dispatched')")
	if err != nil {
		return err
	}
	var failures []error
	for _, candidate := range candidates {
		var err error
		switch candidate.Status {
		case candidatePending:
			var settled string
			_, settled, err = service.candidateEntries(ctx, candidate)
			switch {
			case err != nil:
			case settled != "":
				err = service.supersede(ctx, candidate, settled)
			default:
				candidate.Attempt++
				err = service.setCandidate(ctx, candidate, candidateReady, "")
			}
		case candidateApplying:
			_, err = service.applyCandidate(ctx, candidate, candidatePending)
			if errors.Is(err, errLedgerRejected) || errors.Is(err, errLedgerEntryMissing) {
				// The agent has gone, so somebody has to look again.
				err = service.retryCandidate(ctx, candidate, "the ledger refused the decision")
			}
		case candidateDispatched:
			if service.Now().Unix()-candidate.Changed >= int64(candidateTimeout/time.Second) {
				err = service.retryCandidate(ctx, candidate, "the investigation ended without a decision")
			}
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("ledger candidate %s: %w", candidate.ID, err))
			// Each failure may be a slow timeout, and mail waits for this step.
			if len(failures) == 2 {
				break
			}
		}
	}
	return errors.Join(failures...)
}

// applyCandidate sends the frozen change. A correction does not settle the
// duplicate question, so it returns the candidate to the given status.
func (service *Service) applyCandidate(ctx context.Context, candidate Candidate, afterCorrection string) (Candidate, error) {
	if err := service.Ledger.Apply(ctx, *candidate.Change); err != nil {
		return candidate, err
	}
	status := candidateResolved
	if candidate.Outcome == "correct" {
		status = afterCorrection
	}
	if err := service.setCandidate(ctx, candidate, status, candidate.Notice); err != nil {
		return candidate, err
	}
	candidate.Status = status
	return candidate, nil
}

type candidateDecision struct {
	ID          string            `json:"id"`
	Outcome     string            `json:"outcome"`
	Reason      string            `json:"reason"`
	Versions    map[string]int64  `json:"versions,omitempty"`
	KeepEntryID int64             `json:"keep_entry_id,omitempty"`
	EntryID     int64             `json:"entry_id,omitempty"`
	Fields      map[string]string `json:"fields,omitempty"`
}

var correctableFields = []string{"merchant", "description", "amount", "currency", "date", "category", "card"}

func (decision candidateDecision) validate() error {
	if !safeValue(decision.Reason) || len([]rune(decision.Reason)) > 500 {
		return errors.New("reason is required, on one line of at most 500 characters")
	}
	if decision.Outcome != "merge" && decision.KeepEntryID != 0 {
		return errors.New("keep_entry_id is only for merge")
	}
	if decision.Outcome != "correct" && decision.Outcome != "void" && decision.EntryID != 0 {
		return errors.New("entry_id is only for correct and void")
	}
	if decision.Outcome != "correct" && len(decision.Fields) > 0 {
		return errors.New("fields is only for correct")
	}
	switch decision.Outcome {
	case "merge", "void", "distinct", "blocked":
	case "correct":
		if len(decision.Fields) == 0 {
			return errors.New("correct needs fields")
		}
		for key, value := range decision.Fields {
			if !slices.Contains(correctableFields, key) || !safeValue(value) {
				return errors.New("fields may set only " + strings.Join(correctableFields, ", ") + ", each to a non-empty string")
			}
		}
	default:
		return errors.New("outcome must be merge, distinct, correct, void or blocked")
	}
	return nil
}

func describeEntry(entry LedgerEntry) string {
	parts := []string{}
	for _, value := range []*string{entry.Merchant, entry.Amount, entry.Currency, entry.Date} {
		if value != nil && *value != "" {
			parts = append(parts, *value)
		}
	}
	return strings.Join(parts, " ")
}

// decisionError carries the HTTP status an agent should see.
type decisionError struct {
	status int
	reason string
}

func (err decisionError) Error() string { return err.reason }

// decideCandidate validates and carries out one decision. Callers hold mu.
func (service *Service) decideCandidate(ctx context.Context, decision candidateDecision) (Candidate, error) {
	if err := decision.validate(); err != nil {
		return Candidate{}, decisionError{http.StatusBadRequest, err.Error()}
	}
	found, err := service.Store.candidates(ctx, "id=?", decision.ID)
	if err != nil {
		return Candidate{}, err
	}
	if len(found) != 1 {
		return Candidate{}, decisionError{http.StatusNotFound, "candidate not found"}
	}
	candidate := found[0]
	encoded, err := json.Marshal(decision)
	if err != nil {
		return candidate, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(encoded))
	if candidate.Status == candidateResolved || candidate.Status == candidateApplying || candidate.Status == candidateBlocked {
		if candidate.Decision == digest {
			return candidate, nil // A repeat of the accepted decision.
		}
		if candidate.Status != candidateBlocked {
			return candidate, decisionError{http.StatusConflict, "candidate is already " + candidate.Status + " as " + candidate.Outcome}
		}
	}
	previous := candidate.Status
	// A decision may follow an earlier correction. Start clean.
	candidate.Change, candidate.Notice, candidate.Note = nil, "", ""
	candidate.Decision, candidate.Outcome, candidate.Reason = digest, decision.Outcome, decision.Reason
	if decision.Outcome == "blocked" {
		notice := "Spend ledger: a possible duplicate needs attention\nProblem: " + decision.Reason
		for _, id := range candidate.EntryIDs {
			notice += "\n" + ledgerEntryURL(service.Config.LedgerURL, strconv.FormatInt(id, 10))
		}
		err := service.setCandidate(ctx, candidate, candidateBlocked, notice)
		candidate.Status = candidateBlocked
		return candidate, err
	}
	entries, settled, err := service.candidateEntries(ctx, candidate)
	if err != nil {
		return candidate, decisionError{http.StatusServiceUnavailable, "ledger unavailable; retry this request"}
	}
	if settled != "" {
		if err := service.supersede(ctx, found[0], settled); err != nil {
			return candidate, err
		}
		return candidate, decisionError{http.StatusConflict, "nothing left to decide: " + settled}
	}
	for _, entry := range entries {
		if decision.Versions[strconv.FormatInt(entry.ID, 10)] != entry.Version {
			return candidate, decisionError{http.StatusConflict, fmt.Sprintf("versions must match both current entries; entry %d is at version %d. Read the evidence again", entry.ID, entry.Version)}
		}
	}
	if decision.Outcome == "distinct" {
		err := service.setCandidate(ctx, candidate, candidateResolved, "")
		candidate.Status = candidateResolved
		return candidate, err
	}
	chosen := decision.EntryID
	if decision.Outcome == "merge" {
		chosen = decision.KeepEntryID
	}
	index := slices.IndexFunc(entries, func(entry LedgerEntry) bool { return entry.ID == chosen })
	if index < 0 {
		return candidate, decisionError{http.StatusBadRequest, "keep_entry_id (merge) or entry_id (correct, void) must be one of the candidate's current entries"}
	}
	entry, other := entries[index], entries[1-index]
	body := map[string]any{"operation_id": "chatting:" + candidate.ID + ":" + digest, "reason": decision.Reason, "expected_version": entry.Version}
	change := LedgerChange{Method: http.MethodPost, Path: fmt.Sprintf("/api/entries/%d/%s", entry.ID, decision.Outcome)}
	action := ""
	switch decision.Outcome {
	case "merge":
		body["source_id"], body["expected_source_version"] = other.ID, other.Version
		action = "merged a duplicate\nKept: " + describeEntry(entry) + "\nMerged in: " + describeEntry(other)
	case "void":
		action = "removed an invalid entry\n" + describeEntry(entry)
	case "correct":
		change.Method, change.Path = http.MethodPatch, fmt.Sprintf("/api/entries/%d", entry.ID)
		action = "corrected an entry\n" + describeEntry(entry)
		for _, key := range correctableFields {
			if value, ok := decision.Fields[key]; ok {
				body[key] = value
				action += "\nNew " + key + ": " + value
			}
		}
	}
	change.Body, err = json.Marshal(body)
	if err != nil {
		return candidate, err
	}
	candidate.Change = &change
	candidate.Notice = "Spend ledger: " + action + "\nWhy: " + decision.Reason + "\n" + entry.URL
	links := []string{}
	for _, value := range entries {
		for _, evidence := range value.Evidence {
			if evidence.SourceURL != nil && *evidence.SourceURL != "" && !slices.Contains(links, *evidence.SourceURL) && len(links) < 6 {
				links = append(links, *evidence.SourceURL)
			}
		}
	}
	if len(links) > 0 {
		candidate.Notice += "\nEmails:\n" + strings.Join(links, "\n")
	}
	// Freeze the change first. From here a crash or an outage is finished by
	// the cycle, not by the agent.
	if err := service.setCandidate(ctx, candidate, candidateApplying, ""); err != nil {
		return candidate, err
	}
	candidate.Status = candidateApplying
	applied, err := service.applyCandidate(ctx, candidate, previous)
	if errors.Is(err, errLedgerRejected) || errors.Is(err, errLedgerEntryMissing) {
		// Nothing changed. Put the candidate back so the agent can look again.
		if restoreErr := service.Store.saveCandidate(ctx, found[0], nil); restoreErr != nil {
			return candidate, restoreErr
		}
		return found[0], decisionError{http.StatusConflict, err.Error()}
	}
	if err != nil {
		return candidate, nil // Accepted: still applying, and the cycle retries it.
	}
	return applied, nil
}

type candidateMessage struct {
	MessageID string `json:"message_id"`
	Link      string `json:"link,omitempty"`
	Mail      Mail   `json:"mail"`
	PDFs      bool   `json:"has_attachments"`
}

// candidateMessages finds the stored mail behind the entries' evidence.
func (service *Service) candidateMessages(ctx context.Context, entries []LedgerEntry) (map[string][]candidateMessage, error) {
	effects, err := service.Store.allEffects(ctx, "json_extract(data,'$.kind')='ledger'")
	if err != nil {
		return nil, err
	}
	byEvent := map[string]string{}
	for _, effect := range effects {
		var event struct {
			ID string `json:"event_id"`
		}
		if json.Unmarshal([]byte(effect.Body), &event) == nil && event.ID != "" {
			byEvent[event.ID] = effect.MessageID
		}
	}
	result := map[string][]candidateMessage{}
	for _, entry := range entries {
		key := strconv.FormatInt(entry.ID, 10)
		result[key] = []candidateMessage{}
		for _, evidence := range entry.Evidence {
			id, ok := byEvent[evidence.EventID]
			if !ok {
				continue
			}
			messages, err := service.Store.messages(ctx, "id=?", id)
			if err != nil {
				return nil, err
			}
			for _, message := range messages {
				result[key] = append(result[key], candidateMessage{MessageID: message.ID, Link: service.link(message, ""), Mail: message.Mail, PDFs: len(message.Attachments) > 0})
			}
		}
	}
	return result, nil
}

// registerCandidateRoutes adds the loopback endpoints an investigating agent uses.
func (service *Service) registerCandidateRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/personal-inbox/ledger-candidates", func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet {
			writer.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		id := request.URL.Query().Get("id")
		predicate, args := candidateUnresolved, []any{}
		if id != "" {
			predicate, args = "id=?", []any{id}
		}
		candidates, err := service.Store.candidates(request.Context(), predicate, args...)
		if err != nil {
			http.Error(writer, "storage unavailable", http.StatusServiceUnavailable)
			return
		}
		response := map[string]any{"enabled": service.investigates(), "candidates": candidates}
		if id != "" {
			if len(candidates) != 1 {
				http.Error(writer, "candidate not found", http.StatusNotFound)
				return
			}
			response = map[string]any{"candidate": candidates[0]}
			if candidates[0].Status != candidateResolved && service.investigates() {
				entries, settled, err := service.candidateEntries(request.Context(), candidates[0])
				if err != nil {
					http.Error(writer, "ledger unavailable; try again", http.StatusServiceUnavailable)
					return
				}
				messages, err := service.candidateMessages(request.Context(), entries)
				if err != nil {
					http.Error(writer, "storage unavailable", http.StatusServiceUnavailable)
					return
				}
				response["entries"], response["untrusted_mail_by_entry"] = entries, messages
				if settled != "" {
					response["nothing_to_decide"] = settled
				}
			}
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(response)
	})
	mux.HandleFunc("/api/personal-inbox/ledger-candidates/decide", func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			writer.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !service.investigates() {
			http.Error(writer, "ledger investigation is not enabled", http.StatusConflict)
			return
		}
		var decision candidateDecision
		raw, err := io.ReadAll(io.LimitReader(request.Body, 8193))
		if err != nil || len(raw) > 8192 || strictJSON(raw, &decision) != nil {
			http.Error(writer, "a JSON decision with id, outcome and reason is required", http.StatusBadRequest)
			return
		}
		service.mu.Lock()
		defer service.mu.Unlock()
		candidate, err := service.decideCandidate(request.Context(), decision)
		var refused decisionError
		if errors.As(err, &refused) {
			http.Error(writer, refused.reason, refused.status)
			return
		}
		if err != nil {
			http.Error(writer, "storage unavailable", http.StatusServiceUnavailable)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		if candidate.Status == candidateApplying {
			writer.WriteHeader(http.StatusAccepted)
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"candidate": candidate})
	})
}

// candidateTime is when a new candidate is raised, or zero when no agent
// investigates them.
func (service *Service) candidateTime() int64 {
	if !service.investigates() {
		return 0
	}
	return service.Now().Unix()
}

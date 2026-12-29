package personalinbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// fakeLedger follows the ledger's contract: versions, operation ids, and old
// ids that lead to the entry they were merged into.
type fakeLedger struct {
	entries map[int64]*LedgerEntry
	merged  map[int64]int64
	done    map[string]string
	down    bool
	// dropReply applies the next change but loses the response.
	dropReply bool
	applied   []LedgerChange
}

func (ledger *fakeLedger) Entry(_ context.Context, id int64) (LedgerEntry, error) {
	if ledger.down {
		return LedgerEntry{}, errors.New("ledger connection failed")
	}
	for ledger.merged[id] != 0 {
		id = ledger.merged[id]
	}
	entry, ok := ledger.entries[id]
	if !ok {
		return LedgerEntry{}, errLedgerEntryMissing
	}
	return *entry, nil
}

func (ledger *fakeLedger) Apply(_ context.Context, change LedgerChange) error {
	if ledger.down {
		return errors.New("ledger connection failed")
	}
	var body struct {
		OperationID           string  `json:"operation_id"`
		Reason                string  `json:"reason"`
		ExpectedVersion       int64   `json:"expected_version"`
		SourceID              int64   `json:"source_id"`
		ExpectedSourceVersion int64   `json:"expected_source_version"`
		Date                  *string `json:"date"`
	}
	if json.Unmarshal(change.Body, &body) != nil || body.OperationID == "" || body.Reason == "" {
		return errLedgerRejected
	}
	if previous, ok := ledger.done[body.OperationID]; ok {
		if previous != string(change.Body) {
			return errLedgerRejected
		}
		return nil
	}
	var id int64
	_, _ = fmt.Sscanf(change.Path, "/api/entries/%d", &id)
	entry := ledger.entries[id]
	if entry == nil || entry.Version != body.ExpectedVersion {
		return errLedgerRejected
	}
	switch {
	case strings.HasSuffix(change.Path, "/merge"):
		source := ledger.entries[body.SourceID]
		if source == nil || source.Version != body.ExpectedSourceVersion {
			return errLedgerRejected
		}
		entry.Evidence = append(entry.Evidence, source.Evidence...)
		delete(ledger.entries, body.SourceID)
		ledger.merged[body.SourceID] = id
	case strings.HasSuffix(change.Path, "/void"):
		at := "2026-12-23T00:00:00Z"
		entry.VoidedAt = &at
	default:
		entry.Date = body.Date
	}
	entry.Version++
	ledger.done[body.OperationID] = string(change.Body)
	ledger.applied = append(ledger.applied, change)
	if ledger.dropReply {
		ledger.dropReply = false
		return errors.New("ledger connection failed")
	}
	return nil
}

func candidateFixture(t *testing.T) (*Service, *fakeLedger, CandidateConnector) {
	t.Helper()
	service, _, _, _ := fixture(t)
	service.Config.LedgerURL, service.Config.LedgerTarget = "https://ledger.example", "ledger-log"
	ledger := &fakeLedger{entries: map[int64]*LedgerEntry{}, merged: map[int64]int64{}, done: map[string]string{}}
	service.Ledger = ledger
	return service, ledger, CandidateConnector{Service: service, BaseURL: "http://127.0.0.1:9467"}
}

// deliver records an accepted ledger entry for a stored message.
func deliver(t *testing.T, service *Service, ledger *fakeLedger, entryID int64, amount, body string) {
	t.Helper()
	ctx := context.Background()
	id := fmt.Sprintf("m%d", entryID)
	merchant, currency, date, link := "Leeds Veg Box", "GBP", "2026-12-10", "https://mail.example/"+id
	entry := &LedgerEntry{ID: entryID, Version: 1, Merchant: &merchant, Amount: &amount, Currency: &currency, Date: &date, URL: ledgerEntryURL("https://ledger.example", fmt.Sprint(entryID))}
	entry.Evidence = append(entry.Evidence, struct {
		EventID   string  `json:"event_id"`
		SourceURL *string `json:"source_url"`
	}{"mail:" + id, &link})
	ledger.entries[entryID] = entry
	if err := service.Store.insertMessage(ctx, Message{ID: id, ThreadID: "T" + id, LedgerEligible: true, LedgerDone: true, Mail: Mail{Subject: "Order " + id, Body: body}}); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(map[string]any{"event_id": "mail:" + id, "fields": map[string]any{"merchant": merchant, "amount": amount, "currency": currency, "date": date, "source_url": link}})
	effect := Effect{ID: id + ":ledger", MessageID: id, Kind: "ledger", Target: "https://ledger.example", Status: "done", Receipt: fmt.Sprint(entryID), Body: string(encoded)}
	if err := service.Store.saveLedgerReceipt(ctx, effect, "ledger-log", service.candidateTime()); err != nil {
		t.Fatal(err)
	}
}

func candidate(t *testing.T, service *Service, id string) Candidate {
	t.Helper()
	found, err := service.Store.candidates(context.Background(), "id=?", id)
	if err != nil || len(found) != 1 {
		t.Fatalf("candidate %s: %+v %v", id, found, err)
	}
	return found[0]
}

func reports(t *testing.T, service *Service) []Effect {
	t.Helper()
	effects, err := service.Store.effects(context.Background(), "id LIKE 'ledger-candidate:%'")
	if err != nil {
		t.Fatal(err)
	}
	return effects
}

func advance(t *testing.T, service *Service) {
	t.Helper()
	if err := service.advanceCandidates(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func dispatch(t *testing.T, connector CandidateConnector) []string {
	t.Helper()
	advance(t, connector.Service)
	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{}
	for _, envelope := range envelopes {
		if err := connector.AckEnvelope(context.Background(), envelope.ID); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, envelope.ID)
	}
	return ids
}

func post(t *testing.T, service *Service, path string, value any) (int, string) {
	t.Helper()
	mux := http.NewServeMux()
	service.RegisterRoutes(mux)
	raw, _ := json.Marshal(value)
	recorder := httptest.NewRecorder()
	method := http.MethodPost
	if value == nil {
		method = http.MethodGet
	}
	mux.ServeHTTP(recorder, httptest.NewRequest(method, path, bytes.NewReader(raw)))
	body, _ := io.ReadAll(recorder.Body)
	return recorder.Code, string(body)
}

const decidePath = "/api/personal-inbox/ledger-candidates/decide"

func mergeDecision() map[string]any {
	return map[string]any{"id": "12-13", "outcome": "merge", "reason": "Both quote invoice 991", "keep_entry_id": 12, "versions": map[string]int{"12": 1, "13": 1}}
}

func TestCandidateIsQueuedOnceWithoutMailContent(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "secret first body")
	deliver(t, service, ledger, 13, "30.85", "secret second body")

	notices, err := service.Store.effects(context.Background(), "id=?", "m13:ledger-telegram")
	if err != nil || len(notices) != 1 || strings.Contains(notices[0].Body, "duplicate") || !strings.Contains(notices[0].Body, "https://ledger.example/?entry=13") {
		t.Fatalf("notice should link the entry and not ask for review: %+v %v", notices, err)
	}
	advance(t, service)
	first, err := connector.Poll(context.Background())
	if err != nil || len(first) != 1 {
		t.Fatalf("%+v %v", first, err)
	}
	// Until acknowledged, a restart offers the same event for deduplication.
	again, _ := connector.Poll(context.Background())
	if len(again) != 1 || again[0].DedupeKey != first[0].DedupeKey {
		t.Fatalf("redelivery changed identity: %+v", again)
	}
	encoded, _ := json.Marshal(first[0])
	for _, private := range []string{"secret", "Leeds Veg Box", "30.20", "mail.example"} {
		if strings.Contains(string(encoded), private) {
			t.Fatalf("task carries private content %q", private)
		}
	}
	if err := connector.AckEnvelope(context.Background(), first[0].ID); err != nil {
		t.Fatal(err)
	}
	if ids := dispatch(t, connector); len(ids) != 0 {
		t.Fatalf("queued twice: %v", ids)
	}
	code, body := post(t, service, "/api/personal-inbox/ledger-candidates?id=12-13", nil)
	if code != 200 || !strings.Contains(body, "secret first body") || !strings.Contains(body, "secret second body") || !strings.Contains(body, "https://ledger.example/?entry=12") {
		t.Fatalf("evidence incomplete: %d %s", code, body)
	}
}

func TestDistinctPurchasesAreLeftAloneAndNotRaisedAgain(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "Order 1")
	deliver(t, service, ledger, 13, "30.20", "Order 2")
	dispatch(t, connector)
	decision := map[string]any{"id": "12-13", "outcome": "distinct", "reason": "Orders 1 and 2", "versions": map[string]int{"12": 1, "13": 1}}
	if code, body := post(t, service, decidePath, decision); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	// The same ledger receipt arriving again must not reopen the question.
	effect, _ := service.Store.effects(context.Background(), "id=?", "m13:ledger")
	if err := service.Store.saveLedgerReceipt(context.Background(), effect[0], "ledger-log", service.candidateTime()); err != nil {
		t.Fatal(err)
	}
	if ids := dispatch(t, connector); len(ids) != 0 || len(ledger.applied) != 0 || len(reports(t, service)) != 0 {
		t.Fatalf("distinct purchase was touched: %v %v", ids, ledger.applied)
	}
}

func TestMergeIsAppliedOnceAndReported(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "Invoice 991")
	deliver(t, service, ledger, 13, "30.20", "Payment for invoice 991")
	dispatch(t, connector)
	for range 2 {
		if code, body := post(t, service, decidePath, mergeDecision()); code != 200 {
			t.Fatalf("%d %s", code, body)
		}
	}
	conflicting := mergeDecision()
	conflicting["keep_entry_id"] = 13
	if code, _ := post(t, service, decidePath, conflicting); code != 409 {
		t.Fatalf("changed a settled decision: %d", code)
	}
	sent := reports(t, service)
	if len(ledger.applied) != 1 || len(ledger.entries[12].Evidence) != 2 || len(sent) != 1 {
		t.Fatalf("applied=%v reports=%v", ledger.applied, sent)
	}
	for _, want := range []string{"Both quote invoice 991", "https://ledger.example/?entry=12", "https://mail.example/m12", "https://mail.example/m13"} {
		if !strings.Contains(sent[0].Body, want) {
			t.Fatalf("report lacks %q: %s", want, sent[0].Body)
		}
	}
}

func TestInterruptedMergeIsFinishedByTheCycle(t *testing.T) {
	for _, fault := range []string{"outage", "lost reply"} {
		t.Run(fault, func(t *testing.T) {
			service, ledger, connector := candidateFixture(t)
			deliver(t, service, ledger, 12, "30.20", "")
			deliver(t, service, ledger, 13, "30.20", "")
			dispatch(t, connector)
			if fault == "lost reply" {
				ledger.dropReply = true
			} else {
				// The entries can still be read, but the change does not arrive.
				service.Ledger = failingApply{ledger}
			}
			if code, body := post(t, service, decidePath, mergeDecision()); code != 202 {
				t.Fatalf("%d %s", code, body)
			}
			if len(reports(t, service)) != 0 {
				t.Fatal("reported an unconfirmed change")
			}
			service.Ledger = ledger
			advance(t, service)
			if candidate(t, service, "12-13").Status != candidateResolved || len(ledger.applied) != 1 || len(reports(t, service)) != 1 {
				t.Fatalf("%+v %v", candidate(t, service, "12-13"), ledger.applied)
			}
		})
	}
}

type failingApply struct{ *fakeLedger }

func (failingApply) Apply(context.Context, LedgerChange) error {
	return errors.New("ledger connection failed")
}

func TestStaleEvidenceIsRefusedAndCandidateStaysOpen(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "")
	deliver(t, service, ledger, 13, "30.20", "")
	dispatch(t, connector)
	ledger.entries[13].Version = 2
	for _, outcome := range []string{"merge", "distinct"} {
		decision := mergeDecision()
		decision["outcome"] = outcome
		if outcome == "distinct" {
			delete(decision, "keep_entry_id")
		}
		if code, body := post(t, service, decidePath, decision); code != 409 || !strings.Contains(body, "version 2") {
			t.Fatalf("%s: %d %s", outcome, code, body)
		}
	}
	if len(ledger.applied) != 0 || candidate(t, service, "12-13").Status != candidateDispatched {
		t.Fatal("stale decision had an effect")
	}
}

func TestOverlappingCandidatesFollowMerges(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	for id := int64(12); id <= 14; id++ {
		deliver(t, service, ledger, id, "30.20", "")
	}
	if ids := dispatch(t, connector); len(ids) != 3 {
		t.Fatalf("%v", ids)
	}
	if code, body := post(t, service, decidePath, mergeDecision()); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	// 13 is now part of 12, so 13-14 asks the same question as 12-14.
	stale := map[string]any{"id": "13-14", "outcome": "merge", "reason": "Same", "keep_entry_id": 14, "versions": map[string]int{"13": 1, "14": 1}}
	if code, body := post(t, service, decidePath, stale); code != 409 || !strings.Contains(body, "12-14") {
		t.Fatalf("%d %s", code, body)
	}
	if got := candidate(t, service, "13-14"); got.Status != candidateResolved || got.Outcome != "superseded" {
		t.Fatalf("%+v", got)
	}
	last := map[string]any{"id": "12-14", "outcome": "merge", "reason": "Same", "keep_entry_id": 12, "versions": map[string]int{"12": 2, "14": 1}}
	if code, body := post(t, service, decidePath, last); code != 200 || len(ledger.entries) != 1 {
		t.Fatalf("%d %s", code, body)
	}
}

func TestCorrectionKeepsTheDuplicateQuestionOpen(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "")
	deliver(t, service, ledger, 13, "30.20", "")
	dispatch(t, connector)
	fix := map[string]any{"id": "12-13", "outcome": "correct", "reason": "Due date", "entry_id": 13, "fields": map[string]string{"date": "2026-12-20"}, "versions": map[string]int{"12": 1, "13": 1}}
	if code, body := post(t, service, decidePath, fix); code != 200 || candidate(t, service, "12-13").Status != candidateDispatched {
		t.Fatalf("%d %s", code, body)
	}
	final := map[string]any{"id": "12-13", "outcome": "distinct", "reason": "Different periods", "versions": map[string]int{"12": 1, "13": 2}}
	if code, body := post(t, service, decidePath, final); code != 200 || *ledger.entries[13].Date != "2026-12-20" || len(reports(t, service)) != 1 {
		t.Fatalf("%d %s", code, body)
	}
}

func TestQuietInvestigationIsRetriedThenReported(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "")
	deliver(t, service, ledger, 13, "30.20", "")
	now := service.Now()
	service.Now = func() time.Time { return now }
	seen := map[string]bool{}
	for range candidateAttempts {
		ids := dispatch(t, connector)
		if len(ids) != 1 || seen[ids[0]] {
			t.Fatalf("attempt not queued as new work: %v", ids)
		}
		seen[ids[0]] = true
		now = now.Add(candidateTimeout)
		advance(t, service)
	}
	for range 2 {
		if ids := dispatch(t, connector); len(ids) != 0 {
			t.Fatalf("exceeded attempts: %v", ids)
		}
	}
	if candidate(t, service, "12-13").Status != candidateBlocked || len(reports(t, service)) != 1 {
		t.Fatalf("%+v", candidate(t, service, "12-13"))
	}
	// A late answer still counts.
	if code, body := post(t, service, decidePath, mergeDecision()); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
}

func TestOutageDoesNotUseUpAttempts(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "")
	deliver(t, service, ledger, 13, "30.20", "")
	ledger.down = true
	for range 5 {
		if err := service.advanceCandidates(context.Background()); err == nil {
			t.Fatal("outage must be visible in step health")
		}
	}
	ledger.down = false
	if ids := dispatch(t, connector); len(ids) != 1 || !strings.HasSuffix(ids[0], ":1") {
		t.Fatalf("%v", ids)
	}
}

func TestDecisionCannotReachOtherEntriesOrFields(t *testing.T) {
	service, ledger, connector := candidateFixture(t)
	deliver(t, service, ledger, 12, "30.20", "")
	deliver(t, service, ledger, 13, "30.20", "")
	dispatch(t, connector)
	versions := map[string]int{"12": 1, "13": 1}
	for name, decision := range map[string]map[string]any{
		"other entry":     {"id": "12-13", "outcome": "void", "reason": "x", "entry_id": 99, "versions": versions},
		"other field":     {"id": "12-13", "outcome": "correct", "reason": "x", "entry_id": 12, "versions": versions, "fields": map[string]string{"source_url": "https://evil.example"}},
		"no reason":       {"id": "12-13", "outcome": "distinct", "versions": versions},
		"unknown key":     {"id": "12-13", "outcome": "distinct", "reason": "x", "versions": versions, "path": "/"},
		"unknown verdict": {"id": "12-13", "outcome": "delete", "reason": "x", "versions": versions},
	} {
		if code, body := post(t, service, decidePath, decision); code != 400 {
			t.Fatalf("%s: %d %s", name, code, body)
		}
	}
	if len(ledger.applied) != 0 {
		t.Fatal("invalid decision changed the ledger")
	}
}

func TestLedgerClientSeparatesRefusalsFromOutages(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer agent" {
			t.Error("wrong token")
		}
		switch r.URL.Path {
		case "/api/entries/1":
			fmt.Fprint(w, `{"id":1}`) // A ledger without versions.
		case "/api/entries/2":
			w.WriteHeader(http.StatusNotFound)
		case "/api/entries/3/void":
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"detail":"Entry 3 changed"}`)
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer server.Close()
	client := &LedgerClient{BaseURL: server.URL, Token: "agent", HTTP: server.Client()}
	ctx := context.Background()
	if _, err := client.Entry(ctx, 1); err == nil {
		t.Fatal("accepted an entry that cannot be changed safely")
	}
	if _, err := client.Entry(ctx, 2); !errors.Is(err, errLedgerEntryMissing) {
		t.Fatal(err)
	}
	if err := client.Apply(ctx, LedgerChange{Method: "POST", Path: "/api/entries/3/void", Body: json.RawMessage(`{}`)}); !errors.Is(err, errLedgerRejected) || !strings.Contains(err.Error(), "changed") {
		t.Fatal(err)
	}
	if _, err := client.Entry(ctx, 4); err == nil || errors.Is(err, errLedgerRejected) || errors.Is(err, errLedgerEntryMissing) {
		t.Fatalf("a bad token must stay retryable: %v", err)
	}
}

// Set LEDGER_LIVE_URL, LEDGER_LIVE_INGEST_TOKEN and LEDGER_LIVE_AGENT_TOKEN to a
// DISPOSABLE spend-ledger to check both sides of the contract.
func TestAgainstRealLedger(t *testing.T) {
	base := os.Getenv("LEDGER_LIVE_URL")
	if base == "" {
		t.Skip("LEDGER_LIVE_URL is unset")
	}
	service, _, connector := candidateFixture(t)
	service.Config.LedgerURL = base
	service.Ledger = &LedgerClient{BaseURL: base, Token: os.Getenv("LEDGER_LIVE_AGENT_TOKEN"), HTTP: http.DefaultClient}
	service.Performer = &HandlerPerformer{Config: service.Config, LedgerToken: os.Getenv("LEDGER_LIVE_INGEST_TOKEN"), HTTP: http.DefaultClient}
	ctx := context.Background()
	run := fmt.Sprint(time.Now().UnixNano())
	for _, name := range []string{"a", "b"} {
		id := name + run
		if err := service.Store.insertMessage(ctx, Message{ID: id, LedgerEligible: true, LedgerDone: true, Mail: Mail{Body: "Invoice " + name}}); err != nil {
			t.Fatal(err)
		}
		body := fmt.Sprintf(`{"event_id":"mail:%s","fields":{"merchant":"Shop %s","amount":"4.50","currency":"GBP","date":"2026-12-10","needs_review":true}}`, id, run)
		effect := Effect{ID: id + ":ledger", MessageID: id, Kind: "ledger", Target: base, Status: "done", Body: body}
		receipt, err := service.Performer.Perform(ctx, effect)
		if err != nil {
			t.Fatal(err)
		}
		effect.Receipt = receipt
		if err := service.Store.saveLedgerReceipt(ctx, effect, "ledger-log", service.candidateTime()); err != nil {
			t.Fatal(err)
		}
	}
	dispatch(t, connector)
	open, err := service.Store.candidates(ctx, candidateUnresolved)
	if err != nil || len(open) != 1 {
		t.Fatalf("%+v %v", open, err)
	}
	first, second := fmt.Sprint(open[0].EntryIDs[0]), fmt.Sprint(open[0].EntryIDs[1])
	code, body := post(t, service, "/api/personal-inbox/ledger-candidates?id="+open[0].ID, nil)
	if code != 200 || !strings.Contains(body, "Invoice a") || !strings.Contains(body, "Invoice b") {
		t.Fatalf("%d %s", code, body)
	}
	fix := map[string]any{"id": open[0].ID, "outcome": "correct", "reason": "Due date", "entry_id": open[0].EntryIDs[1], "fields": map[string]string{"date": "2026-12-20", "amount": "4.75"}, "versions": map[string]int{first: 1, second: 1}}
	if code, body := post(t, service, decidePath, fix); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	merge := map[string]any{"id": open[0].ID, "outcome": "merge", "reason": "Same invoice", "keep_entry_id": open[0].EntryIDs[1], "versions": map[string]int{first: 1, second: 2}}
	if code, body := post(t, service, decidePath, merge); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	// Resending the frozen change must be recognised by the real ledger.
	saved := candidate(t, service, open[0].ID)
	if err := service.Ledger.Apply(ctx, *saved.Change); err != nil {
		t.Fatal(err)
	}
	kept, err := service.Ledger.Entry(ctx, open[0].EntryIDs[0])
	if err != nil || kept.ID != open[0].EntryIDs[1] || len(kept.Evidence) != 2 || *kept.Date != "2026-12-20" || *kept.Amount != "4.7500" {
		t.Fatalf("%+v %v", kept, err)
	}
}

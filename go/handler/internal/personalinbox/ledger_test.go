package personalinbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLedgerPerformerUsesOnlyConfiguredEndpointAndToken(t *testing.T) {
	var status = http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/ingest" || r.Header.Get("Authorization") != "Bearer token" {
			t.Error("wrong endpoint or auth")
		}
		w.WriteHeader(status)
		if status == http.StatusOK {
			fmt.Fprint(w, `{"entry":{"id":42},"replayed":true}`)
		}
	}))
	defer server.Close()
	p := &HandlerPerformer{Config: Config{LedgerURL: server.URL}, LedgerToken: "token", HTTP: server.Client()}
	e := Effect{Kind: "ledger", Target: server.URL, Body: `{"event_id":"fixed","fields":{}}`}
	if receipt, err := p.Perform(context.Background(), e); err != nil || receipt != "42" {
		t.Fatalf("receipt=%s err=%v", receipt, err)
	}
	status = http.StatusConflict
	if _, err := p.Perform(context.Background(), e); !errors.Is(err, errLedgerRejected) {
		t.Fatal("conflict must require review")
	}
	status = http.StatusServiceUnavailable
	if _, err := p.Perform(context.Background(), e); err == nil || errors.Is(err, errLedgerRejected) {
		t.Fatal("outage must be retryable")
	}
	e.Target = "https://attacker.example"
	if _, err := p.Perform(context.Background(), e); err == nil {
		t.Fatal("accepted unapproved destination")
	}
}

func TestLedgerReceiptProducesSeparateTelegramDelivery(t *testing.T) {
	ctx := context.Background()
	service, _, _, _ := fixture(t)
	ledgerCalls, telegramCalls := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ingest":
			ledgerCalls++
			if r.Header.Get("Authorization") != "Bearer ledger-secret" {
				t.Error("wrong ledger token")
			}
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["event_id"] == nil {
				t.Error("missing event")
			}
			fields := body["fields"].(map[string]any)
			if _, ok := fields["status"]; ok {
				t.Error("sent removed status")
			}
			if _, ok := fields["kind"]; ok {
				t.Error("sent removed kind")
			}
			fmt.Fprint(w, `{"entry":{"id":42},"replayed":false}`)
		case "/bottg-secret/sendMessage":
			telegramCalls++
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["chat_id"] != "ledger-destination" {
				t.Error("wrong Telegram destination")
			}
			fmt.Fprint(w, `{"ok":true,"result":{"message_id":17}}`)
		default:
			t.Error("unexpected request")
		}
	}))
	defer server.Close()
	service.Config.LedgerURL = server.URL
	service.Config.LedgerTarget = "ledger-destination"
	service.Performer = &HandlerPerformer{Config: service.Config, LedgerToken: "ledger-secret", TelegramToken: "tg-secret", TelegramBase: server.URL, HTTP: server.Client()}
	if err := service.Store.insertMessage(ctx, Message{ID: "one", LedgerEligible: true}); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"kind":"personal_inbox.ledger_result.v1","message_id":"one","relevant":true,"fields":{"merchant":"Shop","amount":"12.50","needs_review":true}}`)
	if invalid, err := service.ledgerResult(ctx, raw); invalid || err != nil {
		t.Fatalf("invalid=%v err=%v", invalid, err)
	}
	if err := service.perform(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.perform(ctx); err != nil {
		t.Fatal(err)
	}
	if ledgerCalls != 1 || telegramCalls != 1 {
		t.Fatalf("ledger=%d telegram=%d", ledgerCalls, telegramCalls)
	}
}

func TestLedgerRetriesFrozenEventAndQueuesNotification(t *testing.T) {
	service, _, _, performer := fixture(t)
	ctx := context.Background()
	service.Config.LedgerURL = "https://ledger.example"
	service.Config.LedgerTarget = "orders"
	message := Message{ID: "message1", ThreadID: "thread1", LedgerEligible: true}
	if err := service.Store.insertMessage(ctx, message); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"kind":"personal_inbox.ledger_result.v1","message_id":"message1","relevant":true,"fields":{"merchant":"Coffee","amount":"12.50","currency":"GBP","status":"paid","kind":"payment","needs_review":true}}`)
	if invalid, err := service.ledgerResult(ctx, raw); invalid || err != nil {
		t.Fatalf("invalid=%v err=%v", invalid, err)
	}
	performer.failKind = "ledger"
	if err := service.perform(ctx); err == nil {
		t.Fatal("missing retry error")
	}
	if len(performer.calls) != 1 {
		t.Fatal("missing first delivery")
	}
	frozen := performer.calls[0].Body
	performer.failKind = ""
	if err := service.perform(ctx); err != nil {
		t.Fatal(err)
	}
	if len(performer.calls) != 2 || performer.calls[1].Body != frozen {
		t.Fatal("retry changed event")
	}
	effects, err := service.Store.effects(ctx, "1=1")
	if err != nil {
		t.Fatal(err)
	}
	if len(effects) != 2 {
		t.Fatalf("effects: %+v", effects)
	}
	if err := service.perform(ctx); err != nil {
		t.Fatal(err)
	}
	if len(performer.calls) != 3 || performer.calls[2].Kind != "telegram" || performer.calls[2].Target != "orders" {
		t.Fatal("missing telegram notification")
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(frozen), &payload); err != nil || payload["event_id"] == "" {
		t.Fatal("missing event identity")
	}
	if invalid, err := service.ledgerResult(ctx, raw); invalid || err != nil {
		t.Fatal("replay rejected")
	}
	effects, err = service.Store.effects(ctx, "1=1")
	if err != nil || len(effects) != 2 {
		t.Fatal("replay duplicated effects")
	}
}

func TestLedgerRejectsUnsafeFacts(t *testing.T) {
	service, _, _, _ := fixture(t)
	ctx := context.Background()
	if err := service.Store.insertMessage(ctx, Message{ID: "message1", LedgerEligible: true}); err != nil {
		t.Fatal(err)
	}
	for _, fields := range []string{
		`{"card":"1234 5678 9999 0000","status":"paid","kind":"payment","needs_review":true}`,
		`{"card":"١٢٣٤٥٦","status":"paid","kind":"payment","needs_review":true}`,
		`{"amount":"12.50","status":"paid","kind":"payment","needs_review":false}`,
		`{"status":"paid","kind":"payment","needs_review":true,"source_url":"https://attacker.example"}`,
	} {
		raw := []byte(`{"kind":"personal_inbox.ledger_result.v1","message_id":"message1","relevant":true,"fields":` + fields + `}`)
		if invalid, err := service.ledgerResult(ctx, raw); !invalid || err != nil {
			t.Fatalf("accepted unsafe facts: %s", fields)
		}
	}
}

func TestLedgerSkipsZeroAmountsButAllowsUnknown(t *testing.T) {
	service, _, _, _ := fixture(t)
	ctx := context.Background()
	service.Config.LedgerURL = "https://ledger.example"
	for _, tc := range []struct {
		id, amount string
		wantEffect bool
	}{
		{"zero", `"0.0000"`, false},
		{"zero-padded", `"000.00"`, false},
		{"positive", `"0.0001"`, true},
		{"unknown", `""`, true},
	} {
		if err := service.Store.insertMessage(ctx, Message{ID: tc.id, LedgerEligible: true}); err != nil {
			t.Fatal(err)
		}
		raw := []byte(`{"kind":"personal_inbox.ledger_result.v1","message_id":"` + tc.id + `","relevant":true,"fields":{"amount":` + tc.amount + `,"status":"ordered","kind":"commitment","needs_review":true}}`)
		if invalid, err := service.ledgerResult(ctx, raw); invalid || err != nil {
			t.Fatalf("%s: invalid=%v err=%v", tc.id, invalid, err)
		}
		effects, err := service.Store.effects(ctx, "id=?", tc.id+":ledger")
		if err != nil || (len(effects) != 0) != tc.wantEffect {
			t.Fatalf("%s: effects=%v err=%v", tc.id, effects, err)
		}
		messages, err := service.Store.messages(ctx, "id=?", tc.id)
		if err != nil || len(messages) != 1 || !messages[0].LedgerDone {
			t.Fatalf("%s: message not completed", tc.id)
		}
	}
}

func TestLedgerMatchesOnlyKnownMerchantAndOrderReference(t *testing.T) {
	service, _, _, _ := fixture(t)
	ctx := context.Background()
	service.Config.LedgerURL = "https://ledger.example"
	service.Config.LedgerTarget = "ledger-log"
	for _, id := range []string{"one", "two", "other", "refund", "renewal"} {
		if err := service.Store.insertMessage(ctx, Message{ID: id, LedgerEligible: true}); err != nil {
			t.Fatal(err)
		}
	}
	result := func(id, merchant, kind string) {
		raw, _ := json.Marshal(map[string]any{"kind": "personal_inbox.ledger_result.v1", "message_id": id, "relevant": true, "order_reference": "ORDER-1234", "fields": map[string]any{"merchant": merchant, "status": "paid", "kind": kind, "needs_review": true}})
		if invalid, err := service.ledgerResult(ctx, raw); invalid || err != nil {
			t.Fatalf("invalid=%v err=%v", invalid, err)
		}
	}
	result("one", "Shop", "payment")
	effects, err := service.Store.effects(ctx, "id=?", "one:ledger")
	if err != nil || len(effects) != 1 {
		t.Fatal(err)
	}
	first := effects[0]
	first.Status = "done"
	first.Receipt = "42"
	if err := service.Store.saveLedgerReceipt(ctx, first, "ledger-log"); err != nil {
		t.Fatal(err)
	}
	result("two", "shop", "payment")
	result("other", "Another shop", "payment")
	result("refund", "Shop", "refund")
	result("renewal", "Shop", "commitment")
	for _, tc := range []struct {
		id   string
		want bool
	}{{"two", true}, {"other", false}, {"refund", false}, {"renewal", false}} {
		effects, err := service.Store.effects(ctx, "id=?", tc.id+":ledger")
		if err != nil || len(effects) != 1 {
			t.Fatal(err)
		}
		var body map[string]any
		if err := json.Unmarshal([]byte(effects[0].Body), &body); err != nil {
			t.Fatal(err)
		}
		_, found := body["entry_id"]
		if found != tc.want {
			t.Fatalf("%s entry association=%v", tc.id, found)
		}
	}
}

func TestLedgerOnlyPublishesEligibleNewMessages(t *testing.T) {
	service, _, broker, _ := fixture(t)
	ctx := context.Background()
	service.Config.LedgerURL = "https://ledger.example"
	for _, message := range []Message{{ID: "old"}, {ID: "new", LedgerEligible: true}} {
		if err := service.Store.insertMessage(ctx, message); err != nil {
			t.Fatal(err)
		}
	}
	if err := service.publishLedger(ctx); err != nil {
		t.Fatal(err)
	}
	if broker.publications[TasksQueue] != 1 || broker.queues[TasksQueue][0].Payload["message_id"] != "new" {
		t.Fatal("unexpected historical extraction")
	}
	if err := service.publishLedger(ctx); err != nil {
		t.Fatal(err)
	}
	if broker.publications[TasksQueue] != 1 {
		t.Fatal("republished before retry interval")
	}
}

func TestInterruptedLedgerDeliveryIsRetryable(t *testing.T) {
	service, _, _, _ := fixture(t)
	ctx := context.Background()
	message := Message{ID: "one"}
	effect := Effect{ID: "one:ledger", MessageID: "one", Kind: "ledger", Status: "inflight", Target: "https://ledger.example", Body: `{}`}
	if err := service.Store.saveMessage(ctx, message, []Effect{effect}); err != nil {
		t.Fatal(err)
	}
	if err := service.Cycle(ctx); err != nil {
		t.Fatal(err)
	}
	effects, err := service.Store.effects(ctx, "id=?", effect.ID)
	if err != nil || len(effects) != 1 {
		t.Fatal(err)
	}
	if effects[0].Status != "done" {
		t.Fatalf("interrupted delivery not retried: %s", effects[0].Status)
	}
}

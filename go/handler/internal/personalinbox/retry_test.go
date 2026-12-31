package personalinbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type funcPerformer func() (string, error)

func (perform funcPerformer) Perform(context.Context, Effect) (string, error) { return perform() }

func insertEffect(t *testing.T, service *Service, effect Effect) {
	t.Helper()
	raw, err := json.Marshal(effect)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Store.db.Exec("INSERT INTO inbox_effects(id,data) VALUES(?,?)", effect.ID, string(raw)); err != nil {
		t.Fatal(err)
	}
}

func TestSafeFailuresRetryForAnHourThenAskForHelp(t *testing.T) {
	for _, recovers := range []bool{true, false} {
		service, _, _, _ := fixture(t)
		ctx := context.Background()
		start := time.Unix(2000000000, 0)
		now, calls := start, 0
		service.Now = func() time.Time { return now }
		service.Performer = funcPerformer(func() (string, error) {
			calls++
			if recovers && calls == 3 {
				return "receipt", nil
			}
			return "", safeToRepeat(errors.New("unreachable"))
		})
		insertEffect(t, service, Effect{ID: "e", Kind: "telegram", Status: "pending"})
		status := func() string {
			effects, err := service.Store.effects(ctx, "id='e'")
			if err != nil || len(effects) != 1 {
				t.Fatalf("%+v %v", effects, err)
			}
			return effects[0].Status
		}
		if err := service.perform(ctx); err == nil || status() != "pending" {
			t.Fatalf("first failure: err=%v status=%s", err, status())
		}
		if err := service.perform(ctx); err != nil || calls != 1 {
			t.Fatalf("retried without a pause: err=%v calls=%d", err, calls)
		}
		for status() == "pending" && now.Sub(start) < 2*time.Hour {
			now = now.Add(time.Minute)
			_ = service.perform(ctx)
		}
		if recovers && (status() != "done" || calls != 3) {
			t.Fatalf("status=%s calls=%d", status(), calls)
		}
		if !recovers && (status() != "uncertain" || now.Sub(start) != time.Hour) {
			t.Fatalf("status=%s after %s", status(), now.Sub(start))
		}
	}
}

func TestInterruptedEffectsResumeOnlyWhenRepeatingIsHarmless(t *testing.T) {
	service, _, _, _ := fixture(t)
	ctx := context.Background()
	service.Config.DryRun = true
	for _, kind := range []string{"file", "linear", "telegram"} {
		insertEffect(t, service, Effect{ID: kind, Kind: kind, Status: "inflight"})
	}
	if err := service.Cycle(ctx); err != nil {
		t.Fatal(err)
	}
	effects, err := service.Store.effects(ctx, "1=1")
	if err != nil || len(effects) != 3 {
		t.Fatalf("%+v %v", effects, err)
	}
	for _, effect := range effects {
		want := map[string]string{"file": "pending", "linear": "pending", "telegram": "uncertain"}[effect.ID]
		if effect.Status != want {
			t.Errorf("%s = %s, want %s", effect.ID, effect.Status, want)
		}
	}
}

func TestPerformerMarksOnlyDuplicateFreeFailuresAsSafe(t *testing.T) {
	service, mail, _, _ := fixture(t)
	var status atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if status.Load() == 0 {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()
	telegram := Effect{Kind: "telegram", Target: "actions", Body: "hi"}
	perform := func(base string, effect Effect) bool {
		performer := &HandlerPerformer{Config: service.Config, Mail: mail, Folders: service.Folders,
			HTTP: server.Client(), TelegramBase: base, LinearURL: base}
		_, err := performer.Perform(context.Background(), effect)
		if err == nil {
			t.Fatal("expected failure")
		}
		return errors.Is(err, errSafeToRepeat)
	}
	for code, want := range map[int64]bool{429: true, 400: false, 502: false, 0: false} {
		status.Store(code)
		if perform(server.URL, telegram) != want {
			t.Errorf("telegram status %d: safe = %v", code, !want)
		}
	}
	status.Store(0)
	if !perform(server.URL, Effect{ID: "e", Kind: "linear", Target: "team", Body: "title"}) {
		t.Error("linear creation should be repeatable")
	}
	if perform(server.URL, Effect{Kind: "telegram", Target: "attacker"}) {
		t.Error("an unapproved destination must not be retried")
	}
	if !perform("http://127.0.0.1:1", telegram) {
		t.Error("unreachable telegram should be retried")
	}
}

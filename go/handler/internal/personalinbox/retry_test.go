package personalinbox

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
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

func TestFailuresRetryForAnHourThenStop(t *testing.T) {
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
			return "", errors.New("outcome unknown")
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
		if !recovers && (status() != "failed" || now.Sub(start) != time.Hour) {
			t.Fatalf("status=%s after %s", status(), now.Sub(start))
		}
	}
}

func TestInterruptedEffectsResume(t *testing.T) {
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
		if effect.Status != "pending" {
			t.Errorf("%s = %s", effect.ID, effect.Status)
		}
	}
}

func TestReopeningClosesEffectsOnceHeldForAPerson(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	insertEffect(t, &Service{Store: store}, Effect{ID: "old", Kind: "telegram", Status: "uncertain"})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if store, err = Open(path); err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	effects, err := store.effects(context.Background(), "id='old'")
	if err != nil || len(effects) != 1 || effects[0].Status != "failed" {
		t.Fatalf("%+v %v", effects, err)
	}
}

package sqlite

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/webhooks"
)

func TestUnownedWorkflowAlertFallback(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	alerts := ciOwner(t, store, "-555")
	filter := &webhooks.Filter{Store: store, Login: "ExampleBot", DeliveryEnabled: true, UnownedFailureAlertChatID: "-555"}
	body := func(id, number, attempt int, conclusion, branch string, events ...string) []byte {
		event := "push"
		if len(events) > 0 {
			event = events[0]
		}
		b, _ := json.Marshal(map[string]any{"action": "completed", "repository": map[string]string{"full_name": "O/R", "default_branch": "main"}, "workflow_run": map[string]any{"id": id, "workflow_id": 20, "run_number": number, "run_attempt": attempt, "head_sha": "abc", "conclusion": conclusion, "event": event, "head_branch": branch}})
		return b
	}
	receive := func(b []byte, delivery, want string) *contracts.TaskQueueMessage {
		t.Helper()
		d, n, err := webhooks.ReceiveGitHub(ctx, store, filter, b, "workflow_run", delivery, time.Now())
		if err != nil || d.Reason != want {
			t.Fatalf("%s: %+v %v", delivery, d, err)
		}
		return n
	}
	failure := body(1, 1, 1, "failure", "main")
	notice := receive(failure, "one", "unowned_workflow_failure_alert")
	routed, err := store.AssignTask(ctx, *notice)
	if err != nil || routed.WorkItemID != alerts.WorkItemID || len(routed.Envelope.ConversationChannels) != 1 || routed.Envelope.ConversationChannels[0].Target != "-555" {
		t.Fatalf("alert route %+v %v", routed, err)
	}
	receive(failure, "duplicate", "duplicate")
	receive(body(2, 2, 1, "cancelled", "main"), "cancel", "workflow_missing_pr_context")
	receive(body(3, 3, 1, "success", "main"), "recovery", "unowned_workflow_recovered_alert")
	receive(body(4, 4, 1, "success", "main"), "success", "unowned_workflow_success")
	receive(body(7, 2, 2, "failure", "main"), "out-of-order", "superseded_workflow")
	receive(body(5, 5, 1, "failure", "feature"), "feature", "workflow_missing_pr_context")
	chained := body(8, 8, 1, "failure", "main", "workflow_run")
	chainedNotice := receive(chained, "chained", "unowned_workflow_failure_alert")
	chainedRoute, err := store.AssignTask(ctx, *chainedNotice)
	if err != nil || chainedRoute.WorkItemID != alerts.WorkItemID {
		t.Fatalf("chained alert route %+v %v", chainedRoute, err)
	}
	receive(chained, "chained-duplicate", "duplicate")
	receive(body(9, 9, 1, "success", "main", "workflow_run"), "chained-recovery", "unowned_workflow_recovered_alert")
	receive(body(10, 10, 1, "failure", "feature", "workflow_run"), "chained-feature", "workflow_missing_pr_context")
	owner := ciOwner(t, store, "-777")
	if err := store.RegisterRun(ctx, owner.TaskID, "https://github.com/o/r/actions/runs/6"); err != nil {
		t.Fatal(err)
	}
	owned := receive(body(6, 6, 1, "failure", "main"), "owned", "registered_run_completed")
	assigned, err := store.AssignTask(ctx, *owned)
	if err != nil || assigned.WorkItemID != owner.WorkItemID {
		t.Fatal(fmt.Sprintf("explicit owner: %+v %v", assigned, err))
	}
}

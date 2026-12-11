package schedule

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/testutil"
)

func TestPollEmitsDueJobWithTaskInstructionsAndRefs(t *testing.T) {
	now := testutil.MustTime(t, "2026-03-09T12:34:56Z")
	connector, err := NewFromSource(&fakeSource{scheduled: []Scheduled{{
		ScheduleID: "sched_daily",
		Job: Job{
			JobName:       "daily-note",
			Content:       "Write the daily note",
			Cron:          "34 12 * * *",
			ContextRefs:   []string{"repo:/workspace/chatting"},
			PromptContext: []string{"Keep it terse."},
		},
	}}}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if len(envelopes) != 1 {
		t.Fatalf("envelopes = %#v", envelopes)
	}
	envelope := envelopes[0]
	if envelope.ID != "cron:daily-note:2026-03-09T12:34:00+00:00" {
		t.Fatalf("ID = %q", envelope.ID)
	}
	if envelope.Content != "Write the daily note" || strings.Join(envelope.ContextRefs, ",") != "repo:/workspace/chatting" {
		t.Fatalf("envelope = %#v", envelope)
	}
	if envelope.ReplyChannel.Type != "log" || envelope.ReplyChannel.Target != "daily-note" {
		t.Fatalf("ReplyChannel = %#v", envelope.ReplyChannel)
	}
	if envelope.PromptContext == nil {
		t.Fatal("PromptContext = nil")
	}
	if got := strings.Join(envelope.PromptContext.TaskInstructions, ","); got != "Keep it terse." {
		t.Fatalf("TaskInstructions = %#v", envelope.PromptContext.TaskInstructions)
	}

	envelopes, err = connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 0 {
		t.Fatalf("second poll envelopes = %#v", envelopes)
	}
}

func TestPollUsesConfiguredTimezoneAndReplyChannel(t *testing.T) {
	connector, err := NewFromSource(&fakeSource{scheduled: []Scheduled{{
		ScheduleID: "sched_morning",
		Job: Job{
			JobName:            "morning",
			Content:            "Morning note",
			Cron:               "5 7 * * *",
			TimezoneName:       "Europe/London",
			ReplyChannelType:   "telegram",
			ReplyChannelTarget: "8605042448",
		},
	}}}, func() time.Time { return testutil.MustTime(t, "2026-07-01T06:05:30Z") })
	if err != nil {
		t.Fatal(err)
	}

	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if len(envelopes) != 1 {
		t.Fatalf("envelopes = %#v", envelopes)
	}
	if envelopes[0].ID != "cron:morning:2026-07-01T06:05:00+00:00" {
		t.Fatalf("ID = %q", envelopes[0].ID)
	}
	if envelopes[0].ReplyChannel.Type != "telegram" || envelopes[0].ReplyChannel.Target != "8605042448" {
		t.Fatalf("ReplyChannel = %#v", envelopes[0].ReplyChannel)
	}
}

type fakeSource struct {
	scheduled []Scheduled
}

func TestPollSkipsStoredBareContextPathAndRunsValidJob(t *testing.T) {
	now := testutil.MustTime(t, "2026-03-09T12:34:56Z")
	source := &fakeSource{scheduled: []Scheduled{
		{ScheduleID: "bad", Job: Job{JobName: "bad", Content: "Bad refs", Cron: "34 12 * * *", ContextRefs: []string{"/workspace/memory"}}},
		{ScheduleID: "good", Job: Job{JobName: "good", Content: "Good refs", Cron: "34 12 * * *", ContextRefs: []string{"repo:/workspace/memory"}}},
	}}
	connector, err := NewFromSource(source, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 1 || envelopes[0].Content != "Good refs" {
		t.Fatalf("invalid stored context must not reach worker or block valid jobs: %+v", envelopes)
	}
}

func (source *fakeSource) ActiveSchedules(context.Context) ([]Scheduled, error) {
	return source.scheduled, nil
}

func TestPollFromSourceStopsRemovedSchedule(t *testing.T) {
	now := testutil.MustTime(t, "2026-03-09T12:34:56Z")
	source := &fakeSource{scheduled: []Scheduled{
		{
			ScheduleID: "sched_a",
			Job: Job{
				JobName: "daily-note",
				Content: "Write the daily note",
				Cron:    "34 12 * * *",
			},
		},
	}}
	connector, err := NewFromSource(source, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	if envelopes, err := connector.Poll(context.Background()); err != nil || len(envelopes) != 1 {
		t.Fatalf("first poll envelopes = %#v err = %v", envelopes, err)
	}

	// Remove the schedule and advance to the next due window; it must not fire.
	source.scheduled = nil
	now = testutil.MustTime(t, "2026-03-10T12:34:56Z")
	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 0 {
		t.Fatalf("removed schedule should not fire: %#v", envelopes)
	}
	if _, ok := connector.states["sched_a"]; ok {
		t.Fatal("state for removed schedule was not pruned")
	}
}

func TestPollFromSourceRecomputesOnCronChange(t *testing.T) {
	now := testutil.MustTime(t, "2026-03-09T11:00:00Z")
	job := Scheduled{
		ScheduleID: "sched_a",
		Job: Job{
			JobName: "daily-note",
			Content: "Write the daily note",
			Cron:    "0 12 * * *",
		},
	}
	source := &fakeSource{scheduled: []Scheduled{job}}
	connector, err := NewFromSource(source, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	if envelopes, err := connector.Poll(context.Background()); err != nil || len(envelopes) != 0 {
		t.Fatalf("initial poll should not fire: %#v err = %v", envelopes, err)
	}

	// Change the cron so the next run moves from 12:00 to 13:00.
	job.Job.Cron = "0 13 * * *"
	source.scheduled = []Scheduled{job}

	now = testutil.MustTime(t, "2026-03-09T12:00:00Z")
	if envelopes, err := connector.Poll(context.Background()); err != nil || len(envelopes) != 0 {
		t.Fatalf("must not fire at the old cron time after a cron change: %#v err = %v", envelopes, err)
	}

	now = testutil.MustTime(t, "2026-03-09T13:00:00Z")
	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 1 {
		t.Fatalf("should fire at the new cron time: %#v", envelopes)
	}
	if envelopes[0].ID != "cron:daily-note:2026-03-09T13:00:00+00:00" {
		t.Fatalf("ID = %q", envelopes[0].ID)
	}
}

func TestPollRecomputesWhenTimezoneChanges(t *testing.T) {
	now := testutil.MustTime(t, "2026-03-09T11:00:00Z")
	job := Scheduled{ScheduleID: "sched_a", Job: Job{JobName: "daily", Content: "hello", Cron: "0 12 * * *", TimezoneName: "UTC"}}
	source := &fakeSource{scheduled: []Scheduled{job}}
	connector, err := NewFromSource(source, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := connector.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	job.Job.TimezoneName = "Europe/Athens"
	source.scheduled = []Scheduled{job}
	if envelopes, err := connector.Poll(context.Background()); err != nil || len(envelopes) != 0 {
		t.Fatalf("edit poll: %v %v", envelopes, err)
	}
	now = testutil.MustTime(t, "2026-03-09T12:00:00Z")
	if envelopes, err := connector.Poll(context.Background()); err != nil || len(envelopes) != 0 {
		t.Fatalf("old time fired: %v %v", envelopes, err)
	}
	now = testutil.MustTime(t, "2026-03-10T10:00:00Z")
	if envelopes, err := connector.Poll(context.Background()); err != nil || len(envelopes) != 1 {
		t.Fatalf("new time: %v %v", envelopes, err)
	}
}

func TestValidateRequiresCompleteReplyChannel(t *testing.T) {
	job := Job{JobName: "daily", Content: "hello", Cron: "0 12 * * *"}
	job.ReplyChannelType = "telegram"
	if err := Validate(job); err == nil {
		t.Fatal("missing target accepted")
	}
	job.ReplyChannelType, job.ReplyChannelTarget = "", "123"
	if err := Validate(job); err == nil {
		t.Fatal("missing type accepted")
	}
	job.ReplyChannelType = "telegram"
	if err := Validate(job); err != nil {
		t.Fatal(err)
	}
}

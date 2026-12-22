import json
import sqlite3
from datetime import datetime, timezone
from io import BytesIO
from unittest.mock import patch

from app.broker import TaskQueueMessage
from app.models import ReplyChannel, TaskEnvelope
from app.model_command import MODELS
from app.state import SQLiteStateStore
from app.worker.speculative_quota import WEEK_SECONDS, eligible_quota, tick

NOW = 2_000_000_000
CONFIG = {
    "enabled": True,
    "repositories": ["/repo"],
    "jobs": [
        {"name": "audit", "prompt": "Audit this repo", "model_tier": "speculative_deep"}
    ],
}


def message(task_id, metadata):
    now = datetime.now(timezone.utc)
    return TaskQueueMessage(
        task_id=task_id,
        trace_id=task_id,
        emitted_at=now,
        work_item_id="item_" + task_id,
        envelope=TaskEnvelope(
            id=task_id,
            source="reminder",
            received_at=now,
            actor=None,
            content="test",
            attachments=[],
            context_refs=[],
            reply_channel=ReplyChannel(type="log", target=task_id, metadata=metadata),
            dedupe_key=task_id,
        ),
    )


def test_ineligible_quota_skips_competing_writer(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.record_codex_quota({"ordinary_usage_allowed": False}, NOW)
    with sqlite3.connect(store.db_path) as writer:
        writer.execute("BEGIN IMMEDIATE")
        assert not tick(store, CONFIG, "http://handler", now=NOW)


def test_unused_week_pacing_survives_moving_estimates_and_restart(tmp_path):
    path = str(tmp_path / "state.db")
    store = SQLiteStateStore(path)

    def record(at, used):
        store.record_codex_quota(
            {
                "ordinary_usage_allowed": True,
                "windows": [
                    {
                        "duration_minutes": 10080,
                        "used_percent": used,
                        "resets_at": at + WEEK_SECONDS,
                    }
                ],
            },
            at,
        )

    record(NOW, 0)
    at = NOW + WEEK_SECONDS * 0.1
    record(at, 0)
    store = SQLiteStateStore(path)
    with store._connect() as db:
        assert eligible_quota(db, at) is None
    record(at + 1, 0)
    with store._connect() as db:
        assert eligible_quota(db, at + 1) is not None
    # Once usage is recorded, pace against the provider's actual window again.
    record(at + 2, 1)
    with store._connect() as db:
        assert eligible_quota(db, at + 2) is None
    # Older observations cannot reset the clock or replace the latest sample.
    record(NOW, 0)
    with store._connect() as db:
        assert (
            db.execute("SELECT count(*) FROM speculative_unused_week").fetchone()[0]
            == 0
        )
    # A later fresh zero balance starts a new clock, rather than inheriting the
    # old one when an unannounced refresh restores the allowance.
    record(at + 3, 0)
    with store._connect() as db:
        assert (
            db.execute(
                "SELECT observed_start FROM speculative_unused_week WHERE id=1"
            ).fetchone()[0]
            == at + 3
        )
        assert eligible_quota(db, at + 3) is None


def test_paced_job_is_submitted_and_rechecked_before_claim(tmp_path):
    import time

    now = time.time()
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.set_speculative_enabled(True)

    def record(at, used, reset):
        store.record_codex_quota(
            {
                "ordinary_usage_allowed": True,
                "windows": [
                    {
                        "duration_minutes": 10080,
                        "used_percent": used,
                        "resets_at": reset,
                    }
                ],
            },
            at,
        )

    # A zero-usage estimate moves forward, yet the observed idle week advances.
    record(now - WEEK_SECONDS * 0.1 - 60, 0, now + WEEK_SECONDS * 0.9 - 60)
    record(now - 2, 0, now + WEEK_SECONDS - 2)
    response = BytesIO(
        json.dumps({"reminder": {"reminder_id": "rem_1", "revision": 1}}).encode()
    )
    with patch(
        "app.worker.speculative_quota.urllib.request.urlopen", return_value=response
    ):
        assert tick(store, CONFIG, "http://handler", now=now)
    speculative = "task:reminder:rem_1:1"
    store.stage_inbox_task(message(speculative, {"speculative_run": "rem_1"}))
    # User activity moves the balance below the halfway-through-week target.
    record(now - 1, 50, now + WEEK_SECONDS / 2)
    assert store.claim_next_inbox_task() is None
    record(time.time(), 39, now + WEEK_SECONDS / 2)
    assert store.claim_next_inbox_task().task_message.task_id == speculative


def test_handler_submission_is_idempotent_and_waits_for_completion(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 80, "resets_at": NOW + 100}
            ],
        },
        NOW,
    )
    result = BytesIO(
        json.dumps({"reminder": {"reminder_id": "rem_1", "revision": 1}}).encode()
    )
    with patch(
        "app.worker.speculative_quota.urllib.request.urlopen", return_value=result
    ) as post:
        assert tick(store, CONFIG, "http://handler", now=NOW)
        body = json.loads(post.call_args.args[0].data)
        assert body["context_refs"] == ["repo:/repo"]
        assert body["idempotency_key"].startswith("speculative:")
        instructions = body["prompt_context"][0]
        assert "Before investigating" in instructions
        assert "same topic, even if nothing worth reporting" in instructions
        assert (
            "audit" in instructions
            and "/repo" in instructions
            and MODELS["speculative_deep"] in instructions
        )
    assert not tick(store, CONFIG, "http://handler", now=NOW)
    assert not tick(store, CONFIG, "http://handler", now=NOW + 181)


def test_retry_after_lost_http_response_reuses_same_request(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 80, "resets_at": NOW + 100}
            ],
        },
        NOW,
    )
    response = BytesIO(
        json.dumps({"reminder": {"reminder_id": "rem_1", "revision": 1}}).encode()
    )
    with patch(
        "app.worker.speculative_quota.urllib.request.urlopen",
        side_effect=[OSError("connection lost"), response],
    ) as post:
        import pytest

        with pytest.raises(OSError):
            tick(store, CONFIG, "http://handler", now=NOW)
        with sqlite3.connect(store.db_path) as db:
            assert (
                db.execute("SELECT request_json FROM speculative_runs").fetchone()[0]
                == post.call_args.args[0].data.decode()
            )
        assert tick(store, CONFIG, "http://handler", now=NOW + 1)
        with sqlite3.connect(store.db_path) as db:
            assert db.execute(
                "SELECT task_id,request_json FROM speculative_runs"
            ).fetchone() == ("task:reminder:rem_1:1", "{}")
        assert (
            post.call_args_list[0].args[0].data == post.call_args_list[1].args[0].data
        )


def test_claim_prioritizes_normal_work_and_rechecks_quota(tmp_path):
    import time

    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.set_speculative_enabled(True)
    now = time.time()
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 80, "resets_at": now + 100}
            ],
        },
        now,
    )
    speculative = "task:reminder:rem_1:1"
    with store._transaction() as db:
        db.execute(
            "INSERT INTO speculative_runs VALUES ('id','audit','/repo','speculative','{}',?,?)",
            (speculative, now),
        )
    store.stage_inbox_task(message(speculative, {"speculative_run": "id"}))
    store.stage_inbox_task(message("normal", {}))
    assert store.claim_next_inbox_task().task_message.task_id == "normal"
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 90, "resets_at": now + 100}
            ],
        },
        now,
    )
    assert store.claim_next_inbox_task() is None
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 80, "resets_at": now + 100}
            ],
        },
        now,
    )
    store.set_speculative_enabled(False)
    assert store.claim_next_inbox_task() is None
    store.set_speculative_enabled(True)
    assert store.claim_next_inbox_task().task_message.task_id == speculative


def test_delivered_closing_followups_do_not_block_idle_speculation(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 80, "resets_at": NOW + 100}
            ],
        },
        NOW,
    )
    for task_id in ("root", "child", "grandchild"):
        store.stage_inbox_task(message(task_id, {}))
    with store._transaction() as db:
        db.execute("UPDATE worker_inbox SET state='completed' WHERE task_id='root'")
        db.execute(
            "UPDATE worker_inbox SET state='closing', parent_task_id='root', reply_delivered_at='2026-01-01T00:00:00Z' WHERE task_id='child'"
        )
        db.execute(
            "UPDATE worker_inbox SET state='closing', parent_task_id='child', reply_delivered_at='2026-01-01T00:00:00Z' WHERE task_id='grandchild'"
        )
    store.stage_inbox_task(message("normal", {}))
    assert not tick(store, CONFIG, "http://handler", now=NOW)
    with store._transaction() as db:
        db.execute("UPDATE worker_inbox SET state='completed' WHERE task_id='normal'")
        db.execute(
            "UPDATE worker_inbox SET reply_delivered_at=NULL WHERE task_id='child'"
        )
    assert not tick(store, CONFIG, "http://handler", now=NOW)
    with store._transaction() as db:
        db.execute(
            "UPDATE worker_inbox SET reply_delivered_at='2026-01-01T00:00:00Z', lease_owner='worker' WHERE task_id='child'"
        )
    assert not tick(store, CONFIG, "http://handler", now=NOW)
    with store._transaction() as db:
        db.execute("UPDATE worker_inbox SET lease_owner=NULL WHERE task_id='child'")
    response = BytesIO(
        json.dumps({"reminder": {"reminder_id": "rem_1", "revision": 1}}).encode()
    )
    with patch(
        "app.worker.speculative_quota.urllib.request.urlopen", return_value=response
    ):
        assert tick(store, CONFIG, "http://handler", now=NOW)

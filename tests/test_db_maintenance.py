import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import pytest

from app.state.maintenance import (
    inspect_inbox,
    prune_worker_diagnostics,
    strip_audit_transcripts,
    maintain_worker,
)
from app.state import SQLiteStateStore
from app.main_db_maintenance import main as maintenance_main


def test_cli_does_not_create_a_missing_database(tmp_path, monkeypatch):
    path = tmp_path / "missing.db"
    monkeypatch.setattr(sys, "argv", ["maintenance", "prune-worker", "--db", str(path)])
    with pytest.raises(sqlite3.OperationalError):
        maintenance_main()
    assert not path.exists()


def test_cli_rejects_nonpositive_batch_before_opening_database(tmp_path, monkeypatch):
    path = tmp_path / "missing.db"
    monkeypatch.setattr(
        sys,
        "argv",
        ["maintenance", "prune-worker", "--db", str(path), "--batch-size", "0"],
    )
    with pytest.raises(SystemExit) as error:
        maintenance_main()
    assert error.value.code == 2
    assert not path.exists()


def test_cli_reports_cleanup_count(tmp_path, monkeypatch, capsys):
    path = tmp_path / "worker.db"
    SQLiteStateStore(str(path))
    monkeypatch.setattr(
        sys, "argv", ["maintenance", "strip-audit-transcripts", "--db", str(path)]
    )
    maintenance_main()
    assert json.loads(capsys.readouterr().out) == {"audit_transcripts_removed": 0}


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "worker.db"
    SQLiteStateStore(str(path))
    connection = sqlite3.connect(path)
    yield connection
    connection.close()


def add_run(connection, task, date, state=None, payload=None):
    detail = payload or {
        "task_id": task,
        "reason_codes": ["executor_reported_errors"],
        "execution_result": {
            "stdout": 'output with "quotes" and\nnewlines',
            "stderr": "diagnostic output",
            "errors": ["real error"],
            "escalation_reason": "needs a larger model",
            "schema_version": "1.0",
        },
    }
    connection.execute(
        """INSERT INTO run_records
           (run_id,envelope_id,source,workflow,latency_ms,result_status,created_at,schema_version)
           VALUES (?,?, 'im','default',1,'success',?,'1.0')""",
        (task, task, date),
    )
    connection.execute(
        """INSERT INTO audit_events
           (run_id,envelope_id,source,workflow,result_status,detail_json,created_at,schema_version)
           VALUES (?,?,'im','default','success',?,?,'1.0')""",
        (task, task, json.dumps(detail), date),
    )
    connection.execute(
        """INSERT INTO worker_activity_events
           (task_id,occurred_at,phase,summary,detail_json)
           VALUES (?,?,'executor_stdout','output','{"content":"full original"}')""",
        (task, date),
    )
    if state:
        connection.execute(
            """INSERT INTO worker_inbox
               (task_id,conversation_id,task_payload_json,state,staged_at,updated_at)
               VALUES (?,'conversation','{}',?,?,?)""",
            (task, state, date, date),
        )
    connection.commit()
    return detail


def test_strip_preserves_metadata_activity_and_is_restartable(database):
    expected = add_run(database, "old", "2026-10-01T00:00:00Z", "completed")
    add_run(database, "other", "2026-11-01T00:00:00Z", "active")
    add_run(
        database, "no-output", "2026-11-01T00:00:00Z", payload={"task_id": "no-output"}
    )
    activity_before = database.execute(
        "SELECT * FROM worker_activity_events"
    ).fetchall()
    assert strip_audit_transcripts(database, batch_size=1) == 2
    del expected["execution_result"]["stdout"]
    del expected["execution_result"]["stderr"]
    actual = json.loads(
        database.execute(
            "SELECT detail_json FROM audit_events WHERE run_id='old'"
        ).fetchone()[0]
    )
    assert actual == expected
    assert (
        database.execute("SELECT * FROM worker_activity_events").fetchall()
        == activity_before
    )
    assert strip_audit_transcripts(database, batch_size=2) == 0
    # A late result from an old supervisor is cleaned by repeating the command.
    add_run(database, "late", "2026-11-05T00:00:00Z", "completed")
    assert strip_audit_transcripts(database) == 1


def test_prune_age_boundary_protects_unfinished_work_and_durable_state(database):
    old = "2026-10-01T00:00:00Z"
    add_run(database, "old", old, "completed")
    add_run(database, "internal-no-inbox", old)
    # Exact cutoff expressed in a different timezone must be retained.
    add_run(database, "boundary", "2026-10-22T02:00:00+02:00", "completed")
    add_run(database, "recent", "2026-11-01T00:00:00Z", "completed")
    for state in ("pending", "attached", "active", "closing"):
        add_run(database, state, old, state)
    for run, date in (
        ("old", old),
        ("orphan", old),
        ("active", old),
        ("boundary", "2026-10-22T02:00:00+02:00"),
        ("recent", "2026-11-01T00:00:00Z"),
    ):
        database.execute(
            """INSERT INTO dead_letters
            (run_id,envelope_json,reason_codes_json,attempt_count,status,created_at,schema_version)
            VALUES (?,'{}','[]',1,'pending',?,'1')""",
            (run, date),
        )
    database.execute(
        """INSERT INTO worker_telegram_history
        (target,message_id,role,attachments_json,occurred_at,created_at)
        VALUES ('chat',1,'user','[]',?,?)""",
        (old, old),
    )
    database.execute(
        """INSERT INTO egress_outbox
        (event_id,task_id,sequence,event_kind,payload_json,publish_state,created_at,updated_at)
        VALUES ('pending','old',1,'incremental','{}','pending',?,?)""",
        (old, old),
    )
    database.commit()
    inbox_before = database.execute("SELECT * FROM worker_inbox").fetchall()
    counts = prune_worker_diagnostics(
        database,
        retention_days=14,
        now=datetime(2026, 11, 5, tzinfo=timezone.utc),
        batch_size=1,
    )
    assert counts == {
        "run_records": 2,
        "dead_letters": 2,
        "audit_events": 2,
        "worker_activity_events": 2,
    }
    assert {row[0] for row in database.execute("SELECT run_id FROM dead_letters")} == {
        "active",
        "boundary",
        "recent",
    }
    assert database.execute("SELECT * FROM worker_inbox").fetchall() == inbox_before
    assert (
        database.execute("SELECT count(*) FROM worker_telegram_history").fetchone()[0]
        == 1
    )
    assert (
        database.execute("SELECT publish_state FROM egress_outbox").fetchone()[0]
        == "pending"
    )
    assert all(
        value == 0
        for value in prune_worker_diagnostics(
            database,
            retention_days=14,
            now=datetime(2026, 11, 5, tzinfo=timezone.utc),
        ).values()
    )
    # Changing the configured window expires the formerly recent completed run.
    assert prune_worker_diagnostics(
        database,
        retention_days=3,
        now=datetime(2026, 11, 5, tzinfo=timezone.utc),
    ) == {
        "run_records": 2,
        "dead_letters": 2,
        "audit_events": 2,
        "worker_activity_events": 2,
    }


@pytest.mark.parametrize("days,batch", [(0, 1), (14, 0)])
def test_invalid_windows_do_not_delete_data(database, days, batch):
    add_run(database, "old", "2026-10-01T00:00:00Z", "completed")
    with pytest.raises(ValueError):
        prune_worker_diagnostics(database, retention_days=days, batch_size=batch)
    assert database.execute("SELECT count(*) FROM run_records").fetchone()[0] == 1


def test_worker_delivery_cleanup_keeps_pending_recent_and_active_sends(database):
    # Twenty-day-old delivery records expire under the same 14-day policy.
    old = (datetime.now(timezone.utc) - timedelta(days=20)).isoformat()
    add_run(database, "active", old, "active")
    for event, task, state, updated in (
        ("expire", "done", "acked", old),
        ("pending", "done", "pending", old),
        ("active", "active", "acked", old),
        ("recent", "done", "acked", "2099-01-01T00:00:00Z"),
    ):
        database.execute(
            """INSERT INTO egress_outbox
            (event_id,task_id,sequence,event_kind,payload_json,publish_state,created_at,updated_at)
            VALUES (?,?,1,'incremental','{}',?,?,?)""",
            (event, task, state, old, updated),
        )
    database.commit()
    assert maintain_worker(database, retention_days=14)["egress_outbox"] == 1
    assert {
        row[0] for row in database.execute("SELECT event_id FROM egress_outbox")
    } == {"pending", "active", "recent"}


def test_scheduled_maintenance_leaves_legacy_transcripts_for_explicit_cleanup(database):
    add_run(database, "legacy", "2026-10-01T00:00:00Z", "active")
    counts = maintain_worker(database, retention_days=14)

    assert "audit_transcripts_removed" not in counts
    assert strip_audit_transcripts(database) == 1
    assert strip_audit_transcripts(database) == 0


def test_scheduled_maintenance_reports_each_phase(database, caplog):
    caplog.set_level("INFO", logger="app.state.maintenance")
    counts = maintain_worker(database, retention_days=14)
    messages = [r.message for r in caplog.records if r.name == "app.state.maintenance"]
    assert len(messages) == len(counts) == 6
    for phase in counts:
        message = next(m for m in messages if f"phase={phase} " in m)
        assert "status=ok" in message
        assert "batches=0" in message


def test_phase_separates_wait_and_hold_across_batches(database, caplog, monkeypatch):
    add_run(database, "a", "2026-10-01T00:00:00Z")
    add_run(database, "b", "2026-10-02T00:00:00Z")
    caplog.set_level("INFO", logger="app.state.maintenance")
    # Phase start, two batches (begin, acquired, committed), phase end.
    clock = iter([0, 1, 3, 7, 8, 9, 15, 16])
    monkeypatch.setattr("app.state.maintenance.monotonic", lambda: next(clock))
    assert strip_audit_transcripts(database, batch_size=1) == 2
    assert len(caplog.records) == 1
    message = caplog.records[0].message
    assert "batches=2 elapsed_ms=16000.000" in message
    assert "wait_ms=3000.000 max_wait_ms=2000.000" in message
    assert "hold_ms=10000.000 max_hold_ms=6000.000" in message
    assert "longest_start=-" not in message


def test_phase_reports_busy_without_claiming_a_lock(database, caplog):
    add_run(database, "expired", "2000-01-01T00:00:00Z", "completed")
    path = database.execute("PRAGMA database_list").fetchone()[2]
    database.execute("PRAGMA busy_timeout=0")
    with sqlite3.connect(path) as writer:
        writer.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            maintain_worker(database, retention_days=14)
    assert "phase=run_records status=SQLITE_BUSY" in caplog.text
    assert "batches=0" in caplog.text
    assert "hold_ms=0.000" in caplog.text
    assert not database.in_transaction


def test_retained_history_needs_no_writer(database):
    add_run(database, "recent", "2099-01-01T00:00:00Z", "completed")
    add_run(database, "protected", "2000-01-01T00:00:00Z", "active")
    path = database.execute("PRAGMA database_list").fetchone()[2]
    database.execute("PRAGMA busy_timeout=0")
    with sqlite3.connect(path) as writer:
        writer.execute("BEGIN IMMEDIATE")
        assert not any(maintain_worker(database, retention_days=14).values())


def test_recheck_protects_changed_rows_and_continues_to_next_batch(database):
    old = "2000-01-01T00:00:00Z"
    add_run(database, "reopened", old, "completed")
    add_run(database, "expired", old, "completed")
    path = database.execute("PRAGMA database_list").fetchone()[2]
    with sqlite3.connect(path) as writer:

        def reopen(sql):
            if sql == "BEGIN IMMEDIATE":
                database.set_trace_callback(None)
                with writer:
                    writer.execute(
                        "UPDATE worker_inbox SET state='active' WHERE task_id='reopened'"
                    )

        database.set_trace_callback(reopen)
        counts = prune_worker_diagnostics(database, retention_days=14, batch_size=1)
    assert counts["run_records"] == 1
    assert database.execute("SELECT run_id FROM run_records").fetchall() == [
        ("reopened",)
    ]
    assert counts["audit_events"] == counts["worker_activity_events"] == 1


def test_outbox_rechecks_delivery_status_before_delete(database):
    database.execute(
        """INSERT INTO egress_outbox
        (event_id,task_id,sequence,event_kind,payload_json,publish_state,created_at,updated_at)
        VALUES ('retry','done',1,'incremental','{}','acked','2000-01-01','2000-01-01')"""
    )
    database.commit()
    path = database.execute("PRAGMA database_list").fetchone()[2]
    with sqlite3.connect(path) as writer:

        def requeue(sql):
            if sql == "BEGIN IMMEDIATE":
                database.set_trace_callback(None)
                with writer:
                    writer.execute("UPDATE egress_outbox SET publish_state='pending'")

        database.set_trace_callback(requeue)
        assert maintain_worker(database, retention_days=14)["egress_outbox"] == 0
    assert database.execute("SELECT publish_state FROM egress_outbox").fetchone() == (
        "pending",
    )


def test_inbox_report_respects_cutoff_and_delivery_state(database):
    cutoff = "2026-12-01T00:00:00Z"
    old = "2026-11-30T23:59:59Z"
    heartbeat = json.dumps(
        {
            "envelope": {
                "source": "internal",
                "reply_channel": {"type": "internal", "target": "heartbeat"},
            }
        }
    )
    other = json.dumps(
        {"envelope": {"source": "im", "content": "private 🦜"}}, ensure_ascii=False
    )
    for task in (
        "heartbeat",
        "ordinary",
        "active",
        "cutoff",
        "delivery",
        "send",
        "lease",
        "child",
        "parent",
    ):
        database.execute(
            """INSERT INTO worker_inbox
        (task_id,conversation_id,task_payload_json,state,staged_at,updated_at,lease_owner,parent_task_id)
        VALUES (?,'conv',?,?,?,?,?,?)""",
            (
                task,
                heartbeat if task == "heartbeat" else other,
                "active" if task in ("active", "child") else "completed",
                old,
                cutoff if task == "cutoff" else old,
                "supervisor" if task == "lease" else None,
                "parent" if task == "child" else None,
            ),
        )
    database.execute(
        "INSERT INTO task_deliveries VALUES ('g','delivery','q','receipt',0)"
    )
    database.execute(
        """INSERT INTO egress_outbox
      (event_id,task_id,sequence,event_kind,payload_json,publish_state,created_at,updated_at)
      VALUES ('e','send',1,'completion','{}','pending_publish',?,?)""",
        (old, old),
    )
    database.commit()
    database.execute("PRAGMA query_only=ON")
    result = inspect_inbox(database, cutoff)
    assert result == {
        "heartbeat": {"rows": 1, "bytes": len(heartbeat.encode())},
        "other": {"rows": 1, "bytes": len(other.encode())},
        "protected": {"rows": 7, "bytes": 7 * len(other.encode())},
    }
    assert inspect_inbox(database, cutoff) == result

    database.execute("PRAGMA query_only=OFF")
    now = datetime(2026, 12, 15, tzinfo=timezone.utc)
    assert maintain_worker(database, retention_days=14, now=now)["worker_inbox"] == 2
    assert {
        row[0]
        for row in database.execute(
            "SELECT task_id FROM worker_inbox WHERE task_payload_json='{}'"
        )
    } == {"heartbeat", "ordinary"}
    assert maintain_worker(database, retention_days=14, now=now)["worker_inbox"] == 0


def test_inbox_cli_uses_read_only_database(database, monkeypatch, capsys):
    path = database.execute("PRAGMA database_list").fetchone()[2]
    connect = sqlite3.connect

    def read_only(filename, **kwargs):
        assert filename.endswith("?mode=ro") and kwargs["uri"]
        return connect(filename, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", read_only)
    monkeypatch.setattr(sys, "argv", ["maintenance", "inspect-inbox", "--db", path])
    maintenance_main()
    assert json.loads(capsys.readouterr().out)["payloads"] == {}


def test_compaction_preserves_routing_and_redelivery(database):
    from app.main_reply import _resolve_telegram_message_id
    from tests.test_worker_inbox import _telegram_task

    path = database.execute("PRAGMA database_list").fetchone()[2]
    store = SQLiteStateStore(path)
    task = _telegram_task(1, content="expired inbox text")
    assert store.stage_inbox_task(task)
    store.finish_inbox_task(parent_task_id=task.task_id)
    database.execute("UPDATE worker_inbox SET updated_at='2000-01-01'")
    database.commit()
    assert maintain_worker(database, retention_days=14)["worker_inbox"] == 1
    assert maintain_worker(database, retention_days=14)["worker_inbox"] == 0
    store = SQLiteStateStore(path)
    assert store.get_inbox_task(task_id=task.task_id) is None
    assert store.inbox_conversation_id(task.task_id) == task.work_item_id
    assert (
        _resolve_telegram_message_id(
            task_id=task.task_id, explicit_value=None, config={"db_path": path}
        )
        == 101
    )
    assert not store.stage_inbox_task(
        task, broker_guid="redelivery", delivery=("queue", "receipt", 1e10)
    )
    assert store.claim_next_inbox_task() is None
    assert store.completed_deliveries()[0]["guid"] == "redelivery"
    assert json.loads(
        database.execute("SELECT task_payload_json FROM worker_inbox").fetchone()[0]
    ) == {"message_id": 101}


def test_inbox_rechecks_new_receipt_before_compacting(database):
    path = database.execute("PRAGMA database_list").fetchone()[2]
    database.execute("""INSERT INTO worker_inbox(task_id,conversation_id,task_payload_json,state,staged_at,updated_at)
        VALUES ('late','conv','{"envelope":{"source":"im"}}','completed','2000-01-01','2000-01-01')""")
    database.commit()

    def redeliver(sql):
        if sql == "BEGIN IMMEDIATE":
            database.set_trace_callback(None)
            with sqlite3.connect(path) as writer:
                writer.execute(
                    "INSERT INTO task_deliveries VALUES ('g','late','q','receipt',0)"
                )

    database.set_trace_callback(redeliver)
    assert maintain_worker(database, retention_days=14)["worker_inbox"] == 0
    assert database.execute("SELECT count(*) FROM task_deliveries").fetchone()[0] == 1

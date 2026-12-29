import json
import logging
import sqlite3
import subprocess
import urllib.error
import time
from unittest.mock import Mock, patch

import pytest

from app.broker.bbmb_client import PickedMessage
from app import personal_inbox_diagnostics as diagnostics
from app.personal_inbox import CodexQuotaExhausted
from app.state import SQLiteStateStore
from app.worker.personal_inbox import open_cache, process_one


@pytest.fixture
def inbox():
    task = {
        "kind": "personal_inbox.digest.v1",
        "digest_id": "private-digest-id",
        "work_item_id": "private-work-id",
        "items": [
            {
                "ref": "private-email-id",
                "from": "private sender",
                "subject": "private subject",
                "body": "private body",
            }
        ],
    }
    broker = Mock()
    broker.pickup_json.return_value = PickedMessage(
        receipt="receipt-1", guid="private-guid", payload=task
    )
    cache = sqlite3.connect(":memory:")
    cache.execute(
        "CREATE TABLE classifications (id TEXT PRIMARY KEY, fingerprint TEXT, result TEXT)"
    )
    yield broker, cache
    cache.close()


def run(inbox):
    broker, cache = inbox
    return process_one(broker, cache, jev_key="private-key", summary_model="model")


def test_ledger_attempts_are_bounded_across_duplicate_deliveries_and_restarts(tmp_path):
    broker = Mock()
    path = str(tmp_path / "cache.db")
    cache = open_cache(path)
    inbox = (broker, cache)
    task = {
        "kind": "personal_inbox.ledger_extract.v1",
        "message_id": "mail1",
        "work_item_id": "personal-inbox:main",
        "mail": {
            "from": "Shop",
            "subject": "Receipt",
            "date": "",
            "body": "Paid £5",
            "incomplete": False,
        },
    }
    broker.pickup_json.return_value = PickedMessage(
        receipt="receipt-1", guid="first", payload=task
    )
    with patch(
        "app.worker.personal_inbox.extract_ledger", side_effect=ValueError("private")
    ) as model:
        for _ in range(2):
            with pytest.raises(ValueError):
                run(inbox)
        cache.close()
        cache = open_cache(path)
        inbox = (broker, cache)
        broker.pickup_json.return_value = PickedMessage(
            receipt="receipt-1", guid="duplicate", payload=task
        )
        assert run(inbox)
        # A duplicate is served from the persisted result, including after a
        # collector restart, without another model invocation.
        assert run(inbox)
        # A changed payload has a different cache fingerprint, but the same
        # email must still retain its exhausted attempt budget.
        changed = {**task, "mail": {**task["mail"], "body": "Paid £5.00"}}
        broker.pickup_json.return_value = PickedMessage(
            receipt="receipt-1", guid="changed", payload=changed
        )
        assert run(inbox)
        assert model.call_count == 3
        result = broker.publish_json.call_args.args[1]
        assert result["ledger_review"] is True
        assert result["relevant"] is False
    cache.close()


def test_ledger_crashes_consume_attempt_budget(inbox):
    broker, cache = inbox
    task = {
        "kind": "personal_inbox.ledger_extract.v1",
        "message_id": "mail2",
        "work_item_id": "personal-inbox:main",
        "mail": {
            "from": "Shop",
            "subject": "Receipt",
            "date": "",
            "body": "Paid £5",
            "incomplete": False,
        },
    }
    broker.pickup_json.return_value = PickedMessage(
        receipt="receipt-1", guid="first", payload=task
    )
    with patch(
        "app.worker.personal_inbox.extract_ledger", side_effect=KeyboardInterrupt
    ) as model:
        for _ in range(3):
            with pytest.raises(KeyboardInterrupt):
                run(inbox)
        assert run(inbox)
        assert model.call_count == 3
        assert broker.publish_json.call_args.args[1]["ledger_review"] is True


def test_quota_failure_pauses_inbox_without_spending_budget_and_recovers(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "worker.db"))
    cache = open_cache(str(tmp_path / "cache.db"))
    broker = Mock()
    task = {
        "kind": "personal_inbox.ledger_extract.v1",
        "message_id": "quota-mail",
        "work_item_id": "personal-inbox:main",
        "mail": {
            "from": "Shop",
            "subject": "Receipt",
            "date": "",
            "body": "Paid £5",
            "incomplete": False,
        },
    }
    broker.pickup_json.return_value = PickedMessage(
        receipt="receipt-1", guid="guid", payload=task
    )

    def process():
        return process_one(
            broker, cache, jev_key="test", summary_model="model", store=store
        )

    with patch(
        "app.worker.personal_inbox.extract_ledger",
        side_effect=ValueError("other failure"),
    ):
        for _ in range(2):
            with pytest.raises(ValueError):
                process()
    broker.pickup_json.reset_mock()
    with patch(
        "app.worker.personal_inbox.extract_ledger",
        side_effect=CodexQuotaExhausted("private"),
    ) as extract:
        with pytest.raises(CodexQuotaExhausted):
            process()
        assert store.codex_quota_blocked()
        assert (
            cache.execute(
                "SELECT attempts FROM ledger_attempts WHERE id=?",
                ("ledger:quota-mail",),
            ).fetchone()[0]
            == 2
        )
        assert not process()
        assert extract.call_count == 1
        assert broker.pickup_json.call_count == 1
        broker.ack.assert_not_called()
        broker.publish_json.assert_not_called()
        # An old successful observation must not override the newer failure.
        store.record_codex_quota({"ordinary_usage_allowed": True, "windows": []}, 0)
        assert not process()
    store.record_codex_quota(
        {"ordinary_usage_allowed": True, "windows": []}, time.time() + 1
    )
    result = {
        "kind": "personal_inbox.ledger_result.v1",
        "message_id": "quota-mail",
        "relevant": True,
        "fields": {"amount": "5.00"},
    }
    with patch(
        "app.worker.personal_inbox.extract_ledger", return_value=result
    ) as extract:
        assert process()
        assert extract.call_count == 1
        assert broker.publish_json.call_args.args[1] == result
    cache.close()


def test_gate_closing_during_unrecognised_failure_preserves_budget(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "worker.db"))
    cache = open_cache(str(tmp_path / "cache.db"))
    broker = Mock()
    task = {
        "kind": "personal_inbox.ledger_extract.v1",
        "message_id": "race",
        "work_item_id": "personal-inbox:main",
        "mail": {
            "from": "Shop",
            "subject": "Receipt",
            "date": "",
            "body": "Paid £5",
            "incomplete": False,
        },
    }
    broker.pickup_json.return_value = PickedMessage(
        receipt="receipt-1", guid="guid", payload=task
    )

    def fails_after_poll(*args, **kwargs):
        store.block_codex_quota()
        raise ValueError("codex exited non-zero")

    with patch(
        "app.worker.personal_inbox.extract_ledger", side_effect=fails_after_poll
    ):
        with pytest.raises(ValueError):
            process_one(
                broker, cache, jev_key="test", summary_model="model", store=store
            )
    assert (
        cache.execute(
            "SELECT attempts FROM ledger_attempts WHERE id=?", ("ledger:race",)
        ).fetchone()[0]
        == 0
    )
    broker.publish_json.assert_not_called()
    broker.ack.assert_not_called()
    cache.close()


def test_digest_validation_failure_has_safe_reason_and_source(inbox, caplog):
    with patch("app.personal_inbox.codex_structured", return_value={"items": []}):
        with pytest.raises(ValueError):
            run(inbox)
    text = caplog.text
    assert "stage=digest" in text
    assert "reason=digest_did_not_account_for_every_email" in text
    assert "source=app.personal_inbox:digest_lines:" in text
    assert "retry=lease" in text
    assert "task_ref=unknown" not in text
    assert "private" not in text
    assert diagnostics.current.get() is None


def test_ack_failure_then_cached_recovery_is_correlated(inbox, caplog):
    broker, _ = inbox
    broker.ack.side_effect = OSError("private-token and email body")
    caplog.set_level(logging.INFO)
    with patch(
        "app.worker.personal_inbox.digest_lines", return_value={"ok": True}
    ) as model:
        with pytest.raises(OSError):
            run(inbox)
        broker.ack.side_effect = None
        assert run(inbox)
    assert model.call_count == 1
    records = [
        r.getMessage() for r in caplog.records if "personal_inbox_" in r.getMessage()
    ]
    assert len(records) == 2
    assert "stage=result_ack" in records[0]
    assert "personal_inbox_completed" in records[1] and "cached=True" in records[1]
    refs = [r.split("task_ref=")[1].split()[0] for r in records]
    assert refs[0] == refs[1]
    assert "private" not in caplog.text


@pytest.mark.parametrize(
    "error,reason",
    [
        (ValueError("private body"), "unexpected_error"),
        (
            ValueError("ledger evidence quote not found in screened email"),
            "ledger_evidence_quote_not_found_in_screened_email",
        ),
        (json.JSONDecodeError("private error", "private output", 0), "invalid_json"),
        (
            subprocess.TimeoutExpired("private command", 10, output="private"),
            "subprocess_timeout",
        ),
        (
            urllib.error.HTTPError(
                "https://private?token=secret", 503, "private", {}, None
            ),
            "http_status_503",
        ),
    ],
)
def test_exception_details_never_include_external_text(error, reason):
    assert diagnostics.failure_details(error)[0] == reason


def test_publish_failure_identifies_stage(inbox, caplog):
    inbox[0].publish_json.side_effect = RuntimeError("private broker response")
    with patch("app.worker.personal_inbox.digest_lines", return_value={}):
        with pytest.raises(RuntimeError):
            run(inbox)
    assert "stage=result_publish" in caplog.text
    assert "private" not in caplog.text


def test_malformed_task_still_goes_to_invalid_queue(inbox, caplog):
    inbox[0].pickup_json.return_value.payload["kind"] = ["private"]
    assert run(inbox)
    assert (
        inbox[0].publish_json.call_args.args[0] == "chatting.personal-inbox.invalid.v1"
    )
    inbox[0].ack.assert_called_once()
    assert "private" not in caplog.text

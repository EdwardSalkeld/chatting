import json
import time
from contextlib import ExitStack
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.state import SQLiteStateStore
from app.worker.main import main


@pytest.mark.parametrize("api_url", [None, "http://127.0.0.1:12345"])
def test_worker_posts_speculative_reminder_to_api_not_egress(tmp_path, api_url):
    db_path = str(tmp_path / "worker.db")
    now = time.time()
    store = SQLiteStateStore(db_path)
    store.record_codex_quota(
        {
            "ordinary_usage_allowed": True,
            "windows": [
                {"duration_minutes": 10080, "used_percent": 80, "resets_at": now + 100}
            ],
        },
        now,
    )
    config = {
        "db_path": db_path,
        "max_loops": 1,
        "activity_port": 0,
        "handler_egress_url": "http://127.0.0.1:9467/egress",
        "speculative_work": {
            "enabled": True,
            "repositories": ["/repo"],
            "jobs": [
                {"name": "cleanup", "prompt": "Review", "model_tier": "speculative"}
            ],
        },
    }
    if api_url:
        config["handler_api_url"] = api_url
    response = BytesIO(
        json.dumps({"reminder": {"reminder_id": "rem_1", "revision": 1}}).encode()
    )
    supervisors = MagicMock()
    supervisors.statuses.return_value = [
        {"state": "idle", "task_id": None, "active_executors": []}
    ]
    with ExitStack() as stack:
        stack.enter_context(
            patch(
                "app.worker.main._parse_args", return_value=SimpleNamespace(config=None)
            )
        )
        stack.enter_context(patch("app.worker.main._load_config", return_value=config))
        stack.enter_context(
            patch("app.worker.main.SupervisorPool", return_value=supervisors)
        )
        for name in (
            "start_worker_activity_server",
            "BBMBQueueAdapter",
            "InboxCollector",
        ):
            stack.enter_context(patch("app.worker.main." + name))
        stack.enter_context(patch("app.worker.codex_quota.QuotaPoller"))
        stack.enter_context(
            patch("app.worker.main.collector_from_environment", return_value=None)
        )
        post = stack.enter_context(
            patch(
                "app.worker.speculative_quota.urllib.request.urlopen",
                return_value=response,
            )
        )
        assert main() == 0
    request = post.call_args.args[0]
    assert request.full_url == (api_url or "http://127.0.0.1:9464") + "/api/reminders"
    assert request.method == "POST"
    assert json.loads(request.data)["idempotency_key"].startswith("speculative:")
    with store._connect() as db:
        assert (
            db.execute("SELECT task_id FROM speculative_runs").fetchone()[0]
            == "task:reminder:rem_1:1"
        )

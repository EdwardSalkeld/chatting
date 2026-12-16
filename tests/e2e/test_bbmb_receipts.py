"""Delivery ownership across worker retries and broker restarts."""

import subprocess
import tempfile
import unittest

from app.broker.bbmb_client import BBMBQueueAdapter, BrokerOperationError
from app.broker.local_bbmb_client import NotFoundError
from tests.e2e.servers import require_bbmb_server, reserve_port, wait_for_port


class DeliveryReceiptTests(unittest.TestCase):
    def test_only_current_worker_can_ack_after_restart(self):
        binary = require_bbmb_server(self).resolve()
        port = reserve_port()
        address = f"127.0.0.1:{port}"
        first = BBMBQueueAdapter(address=address)
        second = BBMBQueueAdapter(address=address)

        with tempfile.TemporaryDirectory() as directory:

            def start():
                process = subprocess.Popen(
                    [binary, f"--port={port}", f"--metrics-port={reserve_port()}"],
                    cwd=directory,
                )
                self.addCleanup(process.wait, timeout=5)
                self.addCleanup(process.kill)
                wait_for_port("127.0.0.1", port)
                return process

            server = start()
            guid = first.publish_json("jobs", {"job": "one"})
            old = first.pickup_json("jobs", timeout_seconds=1)
            assert old is not None
            current = second.pickup_json("jobs", timeout_seconds=30, wait_seconds=5)
            assert current is not None
            self.assertEqual((old.guid, current.guid), (guid, guid))
            self.assertNotEqual(old.receipt, current.receipt)

            server.kill()
            server.wait(timeout=5)
            start()
            with self.assertRaises(BrokerOperationError) as stale:
                first.ack("jobs", old.guid, old.receipt)
            self.assertIsInstance(stale.exception.__cause__, NotFoundError)
            second.ack("jobs", current.guid, current.receipt)
            with self.assertRaises(BrokerOperationError) as duplicate:
                second.ack("jobs", current.guid, current.receipt)
            self.assertIsInstance(duplicate.exception.__cause__, NotFoundError)

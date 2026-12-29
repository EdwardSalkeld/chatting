import socket
import struct
import threading
import time
import unittest

from app.broker.bbmb_client import BBMBQueueAdapter, BrokerOperationError
from app.broker.local_bbmb_client import (
    BBMBError,
    BrokerTimeoutError,
    Client,
    QueueEmptyError,
)


def _encode_string(value: str) -> bytes:
    encoded = value.encode("utf-8")
    return struct.pack(">I", len(encoded)) + encoded


def _frame(command_type: int, payload: bytes) -> bytes:
    return (
        struct.pack(">I", len(payload) + 1) + struct.pack("B", command_type) + payload
    )


class _FakeSocket:
    def __init__(self, responses: list[bytes]):
        self._responses = list(responses)
        self._cursor = 0
        self.sent: list[bytes] = []
        self.connected_to: tuple[str, int] | None = None
        self.closed = False

    def settimeout(self, value: float | None) -> None:
        del value

    def connect(self, address: tuple[str, int]) -> None:
        self.connected_to = address

    def sendall(self, data: bytes) -> None:
        self.sent.append(data)

    def recv(self, size: int) -> bytes:
        if self._cursor >= len(self._responses):
            return b""
        data = self._responses[self._cursor]
        self._cursor += 1
        if len(data) > size:
            self._responses.insert(self._cursor, data[size:])
            return data[:size]
        return data

    def close(self) -> None:
        self.closed = True


class LocalBBMBClientTests(unittest.TestCase):
    def test_queue_discovery(self):
        prefix = "chatting.tasks."
        names = [prefix + "v2.item_a", prefix + "v2.item_b"]
        sock = _FakeSocket(
            [_frame(7, b"\0" + b"".join(map(_encode_string, names))), _frame(7, b"\0")]
        )
        with Client("localhost", socket_factory=lambda: sock) as client:
            self.assertEqual(client.list_available_queues(prefix), names)
            self.assertEqual(client.list_available_queues(prefix), [])
        self.assertEqual(sock.sent, [_frame(7, _encode_string(prefix))] * 2)

    def test_queue_discovery_rejects_partial_results(self):
        for frame in [
            _frame(7, b"\0" + _encode_string("x") + b"\0"),
            _frame(7, b"\4"),
            _frame(6, b"\0"),
        ]:
            sock = _FakeSocket([frame])
            with Client("localhost", socket_factory=lambda: sock) as client:
                with self.assertRaises(BBMBError):
                    client.list_available_queues("jobs.")

    def test_address_parsing(self) -> None:
        for address, expected in (
            ("localhost", ("localhost", 9876)),
            ("127.0.0.1:1234", ("127.0.0.1", 1234)),
            ("[::1]:1234", ("::1", 1234)),
            ("[::1]", ("::1", 9876)),
        ):
            with self.subTest(address=address):
                client = Client(address)
                self.assertEqual((client.host, client.port), expected)

    def test_connects_to_ipv6_broker(self) -> None:
        try:
            listener = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            listener.bind(("::1", 0))
        except OSError as error:
            self.skipTest(f"IPv6 loopback unavailable: {error}")
        self.addCleanup(listener.close)
        listener.listen()
        port = listener.getsockname()[1]
        with Client(f"[::1]:{port}", io_timeout_seconds=1):
            connection, _ = listener.accept()
            connection.close()

    def test_ensure_queue_add_pickup_ack_round_trip(self) -> None:
        ensure_response = _frame(0x01, struct.pack("B", 0x00))
        add_response = _frame(0x02, struct.pack("B", 0x00) + _encode_string("guid-1"))
        pickup_response = _frame(
            0x05,
            struct.pack("B", 0x00)
            + _encode_string("guid-1")
            + _encode_string('{"hello":"world"}')
            + _encode_string("checksum")
            + _encode_string("receipt-1"),
        )
        ack_response = _frame(0x06, struct.pack("B", 0x00))

        fake_socket = _FakeSocket(
            responses=[
                ensure_response[:3],
                ensure_response[3:],
                add_response,
                pickup_response,
                ack_response,
            ]
        )

        client = Client(
            address="127.0.0.1:9876",
            socket_factory=lambda: fake_socket,
        )
        with client:
            client.ensure_queue("chatting.tasks.v1")
            guid = client.add_message("chatting.tasks.v1", '{"hello":"world"}')
            msg = client.pickup_message("chatting.tasks.v1", timeout_seconds=5)
            client.acknowledge("chatting.tasks.v1", msg.guid, msg.receipt)

        self.assertEqual(guid, "guid-1")
        self.assertEqual(msg.guid, "guid-1")
        self.assertEqual(msg.content, '{"hello":"world"}')
        self.assertEqual(fake_socket.connected_to, ("127.0.0.1", 9876))
        self.assertEqual(len(fake_socket.sent), 4)
        self.assertEqual(
            fake_socket.sent[-1],
            _frame(
                0x06,
                _encode_string("chatting.tasks.v1")
                + _encode_string("guid-1")
                + _encode_string("receipt-1"),
            ),
        )
        self.assertEqual(fake_socket.closed, True)

    def test_pickup_requires_a_nonempty_receipt(self):
        body = b"\x00" + b"".join(map(_encode_string, ("guid", "job", "checksum")))
        for suffix in (b"", _encode_string("")):
            sock = _FakeSocket([_frame(0x05, body + suffix)])
            with Client("localhost", socket_factory=lambda: sock) as client:
                with self.assertRaises(BBMBError):
                    client.pickup_message("jobs")
                self.assertEqual(len(sock.sent), 1)

    def test_pickup_payload_includes_wait_seconds_when_configured(self) -> None:
        pickup_empty_response = _frame(0x05, struct.pack("B", 0x01))
        fake_socket = _FakeSocket(responses=[pickup_empty_response])
        client = Client(
            address="127.0.0.1:9876",
            socket_factory=lambda: fake_socket,
        )

        with client:
            with self.assertRaises(QueueEmptyError):
                client.pickup_message(
                    "chatting.tasks.v1", timeout_seconds=5, wait_seconds=4
                )

        expected_payload = (
            _encode_string("chatting.tasks.v1")
            + struct.pack(">I", 5)
            + struct.pack(">I", 4)
        )
        expected_frame = _frame(0x05, expected_payload)
        self.assertEqual(fake_socket.sent, [expected_frame])


class _LocalServer:
    """Accepts connections, reads one request, then optionally replies late."""

    def __init__(self, *, reply: bytes | None = None, delay: float = 0.0) -> None:
        self._reply = reply
        self._delay = delay
        self._stop = threading.Event()
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen()
        self._listener.settimeout(0.05)
        self.address = f"127.0.0.1:{self._listener.getsockname()[1]}"
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        connections: list[socket.socket] = []
        while not self._stop.is_set():
            try:
                conn, _ = self._listener.accept()
            except TimeoutError:
                continue
            connections.append(conn)
            conn.recv(65536)
            if self._reply is not None:
                time.sleep(self._delay)
                conn.sendall(self._reply)
        for conn in connections:
            conn.close()

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)
        self._listener.close()


class LocalBBMBClientTimeoutTests(unittest.TestCase):
    def test_stalled_broker_times_out_and_drops_the_connection(self) -> None:
        server = _LocalServer()
        self.addCleanup(server.close)
        client = Client(address=server.address, io_timeout_seconds=0.1)

        started = time.monotonic()
        with client:
            with self.assertRaises(BrokerTimeoutError):
                client.ensure_queue("chatting.tasks.v1")
            self.assertIsNone(client.sock)

        self.assertLess(time.monotonic() - started, 2.0)

    def test_pickup_timeout_covers_the_broker_wait(self) -> None:
        server = _LocalServer(reply=_frame(0x05, struct.pack("B", 0x01)), delay=0.3)
        self.addCleanup(server.close)
        client = Client(address=server.address, io_timeout_seconds=0.1)

        with client:
            with self.assertRaises(QueueEmptyError):
                client.pickup_message(
                    "chatting.tasks.v1", timeout_seconds=30, wait_seconds=1
                )

    def test_adapter_reports_stalled_pickup_as_failure(self) -> None:
        server = _LocalServer()
        self.addCleanup(server.close)
        adapter = BBMBQueueAdapter(
            address=server.address,
            client_factory=lambda address: Client(
                address=address, io_timeout_seconds=0.1
            ),
        )

        with self.assertRaises(BrokerOperationError):
            adapter.pickup_json("chatting.tasks.v1", timeout_seconds=30)

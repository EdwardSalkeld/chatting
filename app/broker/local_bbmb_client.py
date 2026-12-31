"""Minimal BBMB TCP client vendored into chatting."""

from __future__ import annotations

import hashlib
import socket
import struct
from dataclasses import dataclass
from typing import Callable
from urllib.parse import urlsplit


class BBMBError(Exception):
    """Base BBMB client error."""


class QueueEmptyError(BBMBError):
    """Raised when pickup is called on an empty queue."""


class NotFoundError(BBMBError):
    """Raised when a delivery or file has expired, changed hands or been removed."""


class InvalidChecksumError(BBMBError):
    """Raised when server rejects a message checksum."""


class MessageTooLargeError(BBMBError):
    """Raised when message exceeds BBMB server max size."""


class ServerError(BBMBError):
    """Raised on BBMB internal server errors."""


class BrokerTimeoutError(BBMBError):
    """Raised when the broker does not answer within the I/O timeout."""


class _CommandType:
    ENSURE_QUEUE = 0x01
    ADD_MESSAGE = 0x02
    PICKUP_WITH_RECEIPT = 0x05
    ACKNOWLEDGE = 0x06
    LIST_AVAILABLE_QUEUES = 0x07
    PUT_FILE = 0x08
    GET_FILE = 0x09
    DELETE_FILE = 0x0A


class _StatusCode:
    OK = 0x00
    EMPTY_QUEUE = 0x01
    NOT_FOUND = 0x02
    INVALID_CHECKSUM = 0x03
    MESSAGE_TOO_LARGE = 0x04
    INTERNAL_ERROR = 0x05


MAX_MESSAGE_SIZE = 1024 * 1024  # 1MB
MAX_FILE_SIZE = 64 * 1024 * 1024  # 64MB

# Bounds one request/response exchange. A pickup that asks the broker to wait
# gets the wait added on top, so an idle long poll never trips it.
DEFAULT_IO_TIMEOUT_SECONDS = 30.0


@dataclass(frozen=True)
class Message:
    guid: str
    content: str
    checksum: str
    receipt: str


class Client:
    """Blocking BBMB protocol client."""

    def __init__(
        self,
        address: str = "localhost:9876",
        *,
        socket_factory: Callable[[], socket.socket] | None = None,
        io_timeout_seconds: float = DEFAULT_IO_TIMEOUT_SECONDS,
    ) -> None:
        if not isinstance(address, str) or not address.strip():
            raise ValueError("address is required")
        parsed = urlsplit("//" + address)
        if (
            not parsed.hostname
            or parsed.path
            or parsed.query
            or parsed.fragment
            or parsed.username is not None
        ):
            raise ValueError("address must be a host and optional port")
        self.host = parsed.hostname
        self.port = parsed.port if parsed.port is not None else 9876
        self._socket_factory = socket_factory
        self._io_timeout_seconds = io_timeout_seconds
        self.sock: socket.socket | None = None

    def connect(self) -> None:
        if self._socket_factory is None:
            self.sock = socket.create_connection(
                (self.host, self.port), timeout=self._io_timeout_seconds
            )
            return
        sock = self._socket_factory()
        sock.settimeout(self._io_timeout_seconds)
        try:
            sock.connect((self.host, self.port))
        except BaseException:
            sock.close()
            raise
        self.sock = sock

    def close(self) -> None:
        if self.sock is not None:
            self.sock.close()
            self.sock = None

    def __enter__(self) -> "Client":
        self.connect()
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    def list_available_queues(self, prefix: str) -> list[str]:
        payload = self._round_trip(
            _CommandType.LIST_AVAILABLE_QUEUES, _write_string(prefix)
        )
        if not payload or payload[0] != _StatusCode.OK:
            raise BBMBError("list_available_queues_failed")
        names = []
        offset = 1
        while offset < len(payload):
            name, offset = _read_string(payload, offset)
            names.append(name)
        return names

    def ensure_queue(self, queue_name: str) -> None:
        payload = _write_string(queue_name)
        response_payload = self._round_trip(_CommandType.ENSURE_QUEUE, payload)
        status = struct.unpack("B", response_payload[:1])[0]
        if status != _StatusCode.OK:
            raise BBMBError(f"ensure_queue_failed_status:{status}")

    def add_message(self, queue_name: str, content: str) -> str:
        if len(content) > MAX_MESSAGE_SIZE:
            raise MessageTooLargeError("message exceeds 1MB limit")

        checksum = hashlib.sha256(content.encode("utf-8")).hexdigest()
        payload = _write_string(queue_name)
        payload += _write_string(content)
        payload += _write_string(checksum)

        response_payload = self._round_trip(_CommandType.ADD_MESSAGE, payload)
        status = struct.unpack("B", response_payload[:1])[0]

        if status == _StatusCode.OK:
            guid, _ = _read_string(response_payload, 1)
            return guid
        if status == _StatusCode.INVALID_CHECKSUM:
            raise InvalidChecksumError("server rejected checksum")
        if status == _StatusCode.MESSAGE_TOO_LARGE:
            raise MessageTooLargeError("message too large")
        if status == _StatusCode.INTERNAL_ERROR:
            raise ServerError("server internal error")
        raise BBMBError(f"add_message_failed_status:{status}")

    def pickup_message(
        self,
        queue_name: str,
        timeout_seconds: int = 30,
        wait_seconds: int = 0,
    ) -> Message:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        payload = _write_string(queue_name)
        payload += struct.pack(">I", timeout_seconds)
        if wait_seconds > 0:
            payload += struct.pack(">I", wait_seconds)

        response_payload = self._round_trip(
            _CommandType.PICKUP_WITH_RECEIPT, payload, broker_wait_seconds=wait_seconds
        )
        status = struct.unpack("B", response_payload[:1])[0]

        if status == _StatusCode.OK:
            offset = 1
            guid, offset = _read_string(response_payload, offset)
            content, offset = _read_string(response_payload, offset)
            checksum, offset = _read_string(response_payload, offset)
            receipt, _ = _read_string(response_payload, offset)
            if not receipt:
                raise BBMBError("missing pickup receipt")
            return Message(
                guid=guid, content=content, checksum=checksum, receipt=receipt
            )
        if status == _StatusCode.EMPTY_QUEUE:
            raise QueueEmptyError("queue is empty")
        if status == _StatusCode.INTERNAL_ERROR:
            raise ServerError("server internal error")
        raise BBMBError(f"pickup_message_failed_status:{status}")

    def acknowledge(self, queue_name: str, guid: str, receipt: str) -> None:
        if not receipt:
            raise ValueError("receipt is required")
        payload = _write_string(queue_name)
        payload += _write_string(guid) + _write_string(receipt)

        response_payload = self._round_trip(_CommandType.ACKNOWLEDGE, payload)
        status = struct.unpack("B", response_payload[:1])[0]

        if status == _StatusCode.OK:
            return
        if status == _StatusCode.NOT_FOUND:
            raise NotFoundError("delivery expired, reassigned or already removed")
        if status == _StatusCode.INTERNAL_ERROR:
            raise ServerError("server internal error")
        raise BBMBError(f"acknowledge_failed_status:{status}")

    def put_file(self, data: bytes) -> str:
        if len(data) > MAX_FILE_SIZE:
            raise MessageTooLargeError("file exceeds 64MB limit")
        checksum = hashlib.sha256(data).hexdigest()
        response = self._file_request(
            _CommandType.PUT_FILE, _write_string(checksum) + data
        )
        file_id, _ = _read_string(response, 1)
        return file_id

    def get_file(self, file_id: str) -> bytes:
        """Fetch a file, leaving it in place so a retry can fetch it again."""
        response = self._file_request(_CommandType.GET_FILE, _write_string(file_id))
        checksum, offset = _read_string(response, 1)
        data = response[offset:]
        if hashlib.sha256(data).hexdigest() != checksum:
            raise InvalidChecksumError("file does not match its checksum")
        return data

    def delete_file(self, file_id: str) -> None:
        self._file_request(_CommandType.DELETE_FILE, _write_string(file_id))

    def _file_request(self, command_type: int, payload: bytes) -> bytes:
        response = self._round_trip(command_type, payload)
        status = struct.unpack("B", response[:1])[0]
        if status == _StatusCode.OK:
            return response
        if status == _StatusCode.NOT_FOUND:
            raise NotFoundError("file expired or already removed")
        if status == _StatusCode.INVALID_CHECKSUM:
            raise InvalidChecksumError("server rejected checksum")
        if status == _StatusCode.MESSAGE_TOO_LARGE:
            raise MessageTooLargeError("file too large")
        if status == _StatusCode.INTERNAL_ERROR:
            raise ServerError("server internal error")
        raise BBMBError(f"file_request_failed_status:{status}")

    def _round_trip(
        self, command_type: int, payload: bytes, *, broker_wait_seconds: int = 0
    ) -> bytes:
        sock = _require_socket(self.sock)
        sock.settimeout(self._io_timeout_seconds + max(broker_wait_seconds, 0))
        try:
            self._write_frame(command_type, payload)
            command, response_payload = self._read_frame()
            if command != command_type:
                raise BBMBError("unexpected response command")
        except TimeoutError as error:
            self.close()
            raise BrokerTimeoutError("timed out waiting for broker") from error
        except BaseException:
            # The stream position is unknown after a partial exchange, so the
            # socket must not be reused for another request.
            self.close()
            raise
        return response_payload

    def _write_frame(self, command_type: int, payload: bytes) -> None:
        sock = _require_socket(self.sock)
        length = len(payload) + 1
        frame = struct.pack(">I", length)
        frame += struct.pack("B", command_type)
        frame += payload
        sock.sendall(frame)

    def _read_frame(self) -> tuple[int, bytes]:
        length_bytes = self._recv_exactly(4)
        length = struct.unpack(">I", length_bytes)[0]

        command_type_bytes = self._recv_exactly(1)
        command_type = struct.unpack("B", command_type_bytes)[0]

        payload = self._recv_exactly(length - 1)
        return command_type, payload

    def _recv_exactly(self, size: int) -> bytes:
        sock = _require_socket(self.sock)
        data = bytearray()
        while len(data) < size:
            chunk = sock.recv(min(size - len(data), 1024 * 1024))
            if not chunk:
                raise BBMBError("connection closed by server")
            data += chunk
        return bytes(data)


def _require_socket(sock: socket.socket | None) -> socket.socket:
    if sock is None:
        raise BBMBError("client is not connected")
    return sock


def _write_string(value: str) -> bytes:
    encoded = value.encode("utf-8")
    return struct.pack(">I", len(encoded)) + encoded


def _read_string(data: bytes, offset: int) -> tuple[str, int]:
    if offset + 4 > len(data):
        raise BBMBError("unexpected end of data")

    length = struct.unpack(">I", data[offset : offset + 4])[0]
    offset += 4

    if offset + length > len(data):
        raise BBMBError("unexpected end of data")

    value = data[offset : offset + length].decode("utf-8")
    offset += length
    return value, offset


__all__ = [
    "BBMBError",
    "BrokerTimeoutError",
    "Client",
    "InvalidChecksumError",
    "Message",
    "MessageTooLargeError",
    "NotFoundError",
    "QueueEmptyError",
    "ServerError",
]

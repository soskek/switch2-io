"""Local binary observation/control client; the recorder owns the hardware."""

import json
import math
from pathlib import Path
import socket
import struct
import time
import uuid

from .audio import AudioBlock
from .capture import Frame
from .event_log import EventLog
from .experiment_store import atomic_json, utc_now


def receive_exact(stream, size):
    data = bytearray()
    while len(data) < size:
        block = stream.recv(size-len(data))
        if not block:
            raise EOFError("bridge connection closed")
        data.extend(block)
    return bytes(data)


def send_message(stream, value, payload=b""):
    encoded = json.dumps(dict(value, payload_bytes=len(payload)), allow_nan=False).encode()
    if len(encoded) > 65536 or len(payload) > 32*1024**2:
        raise ValueError("bridge message too large")
    stream.sendall(struct.pack("!I", len(encoded)) + encoded + payload)


def receive_message(stream):
    size = struct.unpack("!I", receive_exact(stream, 4))[0]
    if not 0 < size <= 65536:
        raise ValueError("invalid bridge header size")
    value = json.loads(receive_exact(stream, size))
    if not isinstance(value, dict):
        raise ValueError("bridge header must be an object")
    payload_size = value.pop("payload_bytes", 0)
    if type(payload_size) is not int or not 0 <= payload_size <= 32*1024**2:
        raise ValueError("invalid bridge payload size")
    return value, receive_exact(stream, payload_size)


class BridgeClient:
    """One connection is used sequentially; open another for parallel observers."""

    def __init__(self, path, *, timeout=10):
        self.path = str(path)
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.settimeout(timeout)
        try:
            self.socket.connect(self.path)
        except BaseException:
            self.socket.close()
            raise
        self.frame_id = None
        self.command_id = 0
        self.delivery = "not_sent"
        self.receipt = None

    def request(self, op, **fields):
        try:
            send_message(self.socket, dict(op=op, **fields))
            response, payload = receive_message(self.socket)
        except (EOFError, OSError, ValueError):
            # No request IDs on this stream. A late or partial reply must
            # never become the acknowledgement for a subsequent command.
            self.close()
            raise
        if not response.get("ok"):
            raise RuntimeError(response.get("error", "bridge request failed"))
        return response, payload

    def status(self):
        return self.request("status")[0]["status"]

    def observe(self, after_index=None, timeout=5):
        self.frame_id = None
        response, data = self.request("observe", after_index=after_index, timeout=timeout)
        frame = self._decode_frame(response, data)
        self.frame_id = frame.index
        return frame

    @staticmethod
    def _decode_frame(response, data):
        frame = Frame(rgb=data, source_pts_gaps=response.get("source_pts_gaps"), **response["frame"])
        if len(data) != frame.width*frame.height*3:
            raise ValueError("invalid RGB payload")
        return frame

    def retained_frame(self, index):
        self.frame_id = None
        response, data = self.request("retained_frame", index=index)
        frame = self._decode_frame(response, data)
        if frame.index != index:
            raise ValueError("retained frame index differs")
        return frame

    def audio(self, after_index=None, timeout=5):
        response, data = self.request("audio", after_index=after_index, timeout=timeout)
        block = AudioBlock(pcm_s16le=data, **response["audio"])
        if len(data) != block.samples*block.channels*2:
            raise ValueError("invalid PCM payload")
        return block

    def acquire(self):
        self.receipt = None
        self.delivery = "not_sent"
        self.request("acquire")

    def _command(self, op, **fields):
        self.receipt = None
        self.delivery = "failed_or_unacknowledged"
        result, _ = self.request(op, **fields)
        if op == "release" and "command_id" not in result:
            self.delivery = "not_sent"
            return
        self.command_id = result["command_id"]
        self.delivery = result["delivery"]
        self.receipt = result.get("receipt")

    def send(self, **state):
        self._command("send", frame_id=self.frame_id, state=state)

    def neutral(self):
        self.frame_id = None
        self._command("neutral")

    def release(self):
        self.frame_id = None
        self._command("release")

    def hold(self, seconds, **state):
        if not math.isfinite(seconds) or not 0 < seconds <= 5:
            raise ValueError("bridge hold must be >0 and <=5 seconds")
        deadline = time.monotonic()+seconds
        try:
            while time.monotonic() < deadline:
                self.observe()
                if time.monotonic() >= deadline:
                    break
                self.acquire()
                self.send(**state)
                time.sleep(min(.05, max(0, deadline-time.monotonic())))
        finally:
            self.release()

    def note(self, event, **fields):
        self.request("note", event=event, fields=fields, client_monotonic_ns=time.monotonic_ns())

    def close(self):
        self.frame_id = None
        self.receipt = None
        self.delivery = "disconnected"
        self.socket.close()  # The server releases this connection's lease on EOF.

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class BridgeSession:
    """Optional Session-like adapter. Closing a worker never stops recording."""

    def __init__(self, *, root, socket_path, control=False):
        self.socket_path = socket_path
        self.control = control
        self.directory = Path(root).resolve() / (time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex[:6])
        self.client = None
        self.pad = None
        self.events = None

    def __enter__(self):
        self.directory.mkdir(parents=True, exist_ok=False)
        self.log = EventLog(self.directory / "events.jsonl")
        try:
            self.client = BridgeClient(self.socket_path)
            status = self.client.status()
            if self.control and not status["controller_enabled"]:
                raise ValueError("bridge controller is disabled")
            self.manifest = dict(schema_version=1, source="bridge", status="recording", created_utc=utc_now(),
                                 recording_directory=status["directory"], bridge_id=status["bridge_id"],
                                 controller_delivery="pico_receipt_not_switch_delivery" if status.get("controller_transport")=="uart" else "unacknowledged_udp")
            atomic_json(self.directory / "session.json", self.manifest)
            self.events = self._events
            self.pad = self if self.control else None
            return self
        except BaseException:
            if self.client is not None:
                self.client.close()
            self.log.close()
            raise

    @property
    def command_id(self):
        return self.client.command_id

    @property
    def receipt(self):
        return self.client.receipt

    @property
    def delivery(self):
        return self.client.delivery

    def _events(self, event, **fields):
        self.log(event, **fields)
        self.client.note(event, **fields)

    def observe(self, after_index=None, timeout=5):
        return self.client.observe(after_index, min(timeout, 5))

    def audio(self, after_index=None, timeout=5):
        return self.client.audio(after_index, min(timeout, 5))

    def send(self, **state):
        if not self.control:
            raise RuntimeError("bridge controller is disabled")
        if state:
            self.client.acquire()
            self.client.send(**state)
        else:
            # An explicit neutral also works without a fresh frame when this
            # worker owns the lease; it cannot disturb another controller.
            self.client.neutral()

    def hold(self, seconds, **state):
        if not self.control:
            raise RuntimeError("bridge controller is disabled")
        self.client.hold(seconds, **state)

    def __exit__(self, exc_type, exc_value, traceback):
        failures = []
        try:
            if self.control:
                try:
                    self.client.release()
                except (OSError, EOFError, RuntimeError) as error:
                    failures.append(str(error))
            self.manifest.update(status="failed" if exc_type or failures else "completed",
                                 ended_utc=utc_now(), cleanup_errors=failures)
            if exc_value is not None:
                self.manifest["error"] = str(exc_value)
            atomic_json(self.directory / "session.json", self.manifest)
        finally:
            self.client.close()
            self.log.close()
        if failures and exc_type is None:
            raise RuntimeError("; ".join(failures))

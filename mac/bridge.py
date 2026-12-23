"""Own capture/controller hardware while replaceable workers connect locally.

    .venv/bin/python -m mac.bridge --socket /tmp/switch2ai.sock
    .venv/bin/python -m mac.bridge --socket /tmp/switch2ai-test.sock --synthetic --encoder libx264

The bridge records continuously across client disconnects. Input leases expire;
it never repeats a worker's last action on that worker's behalf.
"""

import argparse
from dataclasses import asdict
import math
import os
from pathlib import Path
import signal
import select
import socket
import socketserver
import stat
import threading
import time
import uuid

from .bridge_client import BridgeClient, receive_message, send_message
from .capture import CaptureConfig
from .experiment_store import atomic_json, directory_bytes, exclusive_lock
from .pico_pad import DEFAULT_HOST
from .session import Session
from .signal_health import inspect_signal


class BridgeState:
    def __init__(self, session, *, lease_seconds=.3, observation_max_age_seconds=.5):
        self.session = session
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease duration must be finite and positive")
        self.lease_seconds = lease_seconds
        if not math.isfinite(observation_max_age_seconds) or not 0 < observation_max_age_seconds <= .5:
            raise ValueError("maximum observation age must be >0 and <=.5 seconds")
        self.observation_max_age_ns = int(observation_max_age_seconds * 1e9)
        self.lock = threading.RLock()
        self.owner = None
        self.expires = 0
        self.released_ns = None
        self.stopping = threading.Event()
        self.bridge_id = uuid.uuid4().hex
        self.started = time.monotonic()
        self.clients = set()
        self.closed = False
        self.error = None
        self.signal_health = dict(status="unverified", reason="no frame inspected yet")
        self.signal_frame = -1
        self.signal_blocked = False
        self.signal_recovery_since = None

    def inspect_frame(self, frame):
        with self.lock:
            if frame.index <= self.signal_frame:
                return
            config = self.session.config
            health = inspect_signal(frame, video_device=config.video_device, synthetic=config.synthetic)
            self.signal_frame = frame.index
            if health["status"] != self.signal_health["status"]:
                self.session.events("capture_signal_changed", frame_id=frame.index, **health)
            self.signal_health = health
            if health["status"] == "known_no_signal":
                self.signal_blocked = True
                self.signal_recovery_since = None
                self._release("capture_no_signal")
            elif self.signal_blocked:
                # The hardware OSD can alternate with black frames. A black
                # interval must not briefly reopen the controller lease.
                if health.get("blank",False):
                    self.signal_recovery_since = None
                elif self.signal_recovery_since is None:
                    self.signal_recovery_since = time.monotonic()
                elif time.monotonic()-self.signal_recovery_since >= .5:
                    self.signal_blocked = False
                    self.session.events("capture_signal_recovery",frame_id=frame.index,
                                        status="unverified",content_verified=False)

    def _release(self, reason):
        if self.owner is None:
            return
        owner, self.owner = self.owner, None
        failures = []
        for index in range(3):
            if index:
                time.sleep(.02)
            try:
                self.session.pad.send()
            except OSError as error:
                failures.append(str(error))
        self.released_ns = time.monotonic_ns()
        if failures:
            # A request handler can catch the exception to report it over IPC.
            # Keep the failure visible to the recording supervisor as well.
            self.error = RuntimeError("controller release failed: " + "; ".join(failures))
            self.stopping.set()
        self.session.events("controller_lease_released", client_id=owner, reason=reason, errors=failures)
        if failures:
            raise self.error

    def _pad_result(self):
        pad = self.session.pad
        return dict(command_id=pad.command_id,
                    delivery=getattr(pad, "delivery", "unacknowledged"),
                    receipt=getattr(pad, "receipt", None))

    def _send(self, state):
        try:
            self.session.pad.send(**state)
        except OSError as error:
            self.error = error
            self.stopping.set()
            self._release("controller_transport_failure")
            raise

    def expire(self):
        with self.lock:
            if self.owner is not None and time.monotonic() >= self.expires:
                self._release("input_deadline")

    def disconnected(self, client):
        with self.lock:
            self.clients.discard(client)
            if not self.closed:
                if self.owner == client:
                    self._release("client_disconnected")
                self.session.events("bridge_client_disconnected", client_id=client)

    def status(self):
        with self.lock:
            return dict(bridge_id=self.bridge_id, directory=str(self.session.directory),
                        capture=asdict(self.session.config), uptime_s=time.monotonic()-self.started,
                        frames=self.session.capture.frames_received,
                        audio_blocks=self.session.capture.audio_blocks_received,
                        recording_quality=self.session.capture.quality_snapshot(),
                        controller_enabled=self.session.pad is not None,
                        controller_leased=self.owner is not None,
                        controller_transport=None if self.session.pad is None else getattr(self.session.pad,"transport","udp"),
                        clients=len(self.clients), lease_seconds=self.lease_seconds,
                        observation_max_age_seconds=self.observation_max_age_ns / 1e9,
                        signal_health=dict(self.signal_health),signal_blocked=self.signal_blocked)

    def command(self, client, request, observed):
        op = request.get("op")
        if op in ("observe", "retained_frame"):
            # Neither a failed observation nor a historical frame authorizes input.
            observed.clear()
            if op == "retained_frame":
                frame = self.session.capture.retained_frame(request.get("index"))
            else:
                timeout = request.get("timeout", 5)
                if not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or not 0 < timeout <= 5:
                    raise ValueError("observation timeout must be >0 and <=5")
                frame = self.session.observe(request.get("after_index"), timeout)
                self.inspect_frame(frame)
                observed["index"] = frame.index
                observed["captured"] = frame.capture_monotonic_ns or frame.received_monotonic_ns
            metadata = dict(index=frame.index, source_pts_s=frame.source_pts_s,
                            received_monotonic_ns=frame.received_monotonic_ns,
                            width=frame.width, height=frame.height, capture_monotonic_ns=frame.capture_monotonic_ns)
            return dict(frame=metadata, source_pts_gaps=frame.source_pts_gaps), frame.rgb
        if op == "audio":
            timeout = request.get("timeout", 5)
            if not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or not 0 < timeout <= 5:
                raise ValueError("audio timeout must be >0 and <=5")
            block = self.session.audio(request.get("after_index"), timeout)
            metadata = dict(index=block.index, source_pts_s=block.source_pts_s,
                            received_monotonic_ns=block.received_monotonic_ns,
                            samples=block.samples, sample_rate=block.sample_rate, channels=block.channels,
                            capture_monotonic_ns=block.capture_monotonic_ns)
            return dict(audio=metadata), block.pcm_s16le
        with self.lock:
            if self.closed or self.stopping.is_set():
                raise RuntimeError("bridge is stopping")
            self.expire()
            if op == "status":
                return dict(status=self.status()), b""
            if op == "note":
                fields = request.get("fields", {})
                if not isinstance(fields, dict) or not isinstance(request.get("event"), str):
                    raise ValueError("note requires an event name and fields object")
                self.session.events("client_event", client_id=client, name=request["event"],
                                    fields=fields, client_monotonic_ns=request.get("client_monotonic_ns"))
                return {}, b""
            if op == "stop":
                self._release("stop_command")
                self.stopping.set()
                return {}, b""
            if op == "release":
                if self.owner == client:
                    self._release("client_release")
                    return self._pad_result(), b""
                return {}, b""
            if op not in ("acquire", "send", "neutral"):
                raise ValueError("unknown bridge operation")
            if self.session.pad is None:
                raise ValueError("controller is disabled")
            if self.owner not in (None, client):
                raise RuntimeError("another client owns the controller")
            if op == "neutral":
                if self.owner == client:
                    self._release("client_neutral")
                else:
                    self._send({})
                    self.released_ns = time.monotonic_ns()
                return self._pad_result(), b""
            if self.signal_blocked:
                self._release("capture_no_signal")
                raise RuntimeError("capture reports No Signal; restore HDMI before input")
            if op == "acquire":
                if self.owner is None:
                    self.owner = client
                    self.expires = time.monotonic()+self.lease_seconds
                    self.session.events("controller_lease_acquired", client_id=client)
                return {}, b""
            if self.owner != client:
                raise RuntimeError("acquire controller before sending")
            captured = observed.get("captured")
            if (request.get("frame_id") != observed.get("index") or captured is None
                    or (self.released_ns is not None and captured <= self.released_ns)
                    or not 0 <= time.monotonic_ns()-captured <= self.observation_max_age_ns):
                self._release("stale_client_observation")
                raise RuntimeError("a fresh observation is required before input")
            state = request.get("state", {})
            if not isinstance(state, dict):
                raise ValueError("controller state must be an object")
            self._send(state)
            self.expires = time.monotonic()+self.lease_seconds
            self.session.events("bridge_action", client_id=client, frame_id=observed["index"],
                                command_id=self.session.pad.command_id)
            return self._pad_result(), b""


class BridgeHandler(socketserver.BaseRequestHandler):
    def handle(self):
        state = self.server.state
        client = uuid.uuid4().hex
        self.request.settimeout(1)
        observed = {}
        with state.lock:
            if state.closed:
                return
            state.clients.add(client)
            state.session.events("bridge_client_connected", client_id=client)
        try:
            while not state.stopping.is_set():
                if not select.select([self.request], [], [], .1)[0]:
                    continue
                try:
                    request, payload = receive_message(self.request)
                except socket.timeout:
                    # Partial frames cannot be retried; idle connections wait in
                    # select while the independent watchdog expires input leases.
                    break
                if payload:
                    raise ValueError("requests do not accept binary payloads")
                try:
                    result, data = state.command(client, request, observed)
                    send_message(self.request, dict(ok=True, **result), data)
                except (ValueError, TypeError, KeyError, RuntimeError, OSError) as error:
                    send_message(self.request, dict(ok=False, error=str(error)))
        except (OSError, EOFError, ValueError):
            pass
        finally:
            state.disconnected(client)


class BridgeServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    block_on_close = False


def serve(path, session, *, seconds, max_bytes, min_free_bytes, lease_seconds=.3,
          observation_max_age_seconds=.5):
    import shutil
    path = Path(path).absolute()
    state = BridgeState(session, lease_seconds=lease_seconds,
                        observation_max_age_seconds=observation_max_age_seconds)
    # The lock prevents two launchers from replacing each other's socket.
    with exclusive_lock(str(path)+".lock"):
        if path.exists() or path.is_symlink():
            info = path.lstat()
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
                raise FileExistsError(path)
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as check:
                try:
                    check.connect(str(path))
                except ConnectionRefusedError:
                    path.unlink()
                else:
                    raise RuntimeError("bridge socket is already in use")
        def lease_watchdog():
            while not state.stopping.wait(.01):
                try:
                    state.expire()
                except Exception as error:
                    state.error = error
                    state.stopping.set()

        watchdog = threading.Thread(target=lease_watchdog, name="input-lease-watchdog", daemon=True)
        next_storage = 0
        ended_by = "deadline"
        server = BridgeServer(str(path), BridgeHandler)
        server.state = state
        server.timeout = .01
        path.chmod(0o600)
        atomic_json(session.directory / "bridge.json", dict(socket=str(path), pid=os.getpid(),
                    bridge_id=state.bridge_id, status="running", max_bytes=max_bytes, min_free_bytes=min_free_bytes))
        print(__import__("json").dumps(dict(event="ready", socket=str(path), **state.status())), flush=True)
        old_term = signal.signal(signal.SIGTERM, lambda *_: state.stopping.set())
        watchdog.start()
        try:
            state.inspect_frame(session.observe(timeout=20))
            while time.monotonic()-state.started < seconds and not state.stopping.is_set():
                state.inspect_frame(session.observe(timeout=.5))
                if time.monotonic() >= next_storage:
                    if directory_bytes(session.directory) >= max_bytes or shutil.disk_usage(session.directory).free < min_free_bytes:
                        ended_by = "storage_limit"
                        raise RuntimeError("bridge recording storage limit")
                    next_storage = time.monotonic()+1
                server.handle_request()
            if state.stopping.is_set():
                if state.error is not None:
                    raise state.error
                ended_by = "stop_requested"
        except BaseException:
            if ended_by != "storage_limit":
                ended_by = "failed"
            raise
        finally:
            signal.signal(signal.SIGTERM, old_term)
            release_error = None
            with state.lock:
                try:
                    state._release(ended_by)
                except Exception as error:
                    release_error = error
                finally:
                    state.closed = True
                    state.stopping.set()
                if state.error is not None or release_error is not None:
                    ended_by = "failed"
            watchdog.join(timeout=2)
            server.server_close()
            path.unlink(missing_ok=True)
            session.events("bridge_stopped", reason=ended_by)
            atomic_json(session.directory / "bridge.json", dict(socket=str(path), pid=os.getpid(),
                        bridge_id=state.bridge_id, status="stopped", reason=ended_by,
                        release_error=None if release_error is None else str(release_error),
                        controller_error=None if state.error is None else str(state.error)))
            if release_error is not None:
                raise release_error
            if state.error is not None:
                raise state.error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", default=f"/tmp/switch2ai-{os.getuid()}.sock")
    parser.add_argument("--root", default="runs/bridge")
    parser.add_argument("--seconds", type=float, default=3600)
    parser.add_argument("--segment-seconds", type=float, default=60)
    parser.add_argument("--max-gib", type=float, default=20)
    parser.add_argument("--min-free-gib", type=float, default=2)
    parser.add_argument("--lease-seconds", type=float, default=.3)
    parser.add_argument("--observation-max-age", type=float, default=.5,
                        help="Maximum age in seconds of an observation used for controller input.")
    parser.add_argument("--synthetic", action="store_true")
    parser.add_argument("--retain-recent-frames", action="store_true",
                        help="Allow read-only exact lookups of up to 16 recent RGB frames (12 MiB, 250 ms).")
    parser.add_argument("--paired-logs", action="store_true",
                        help="write the event and source FFmpeg logs to a bounded shared journal during capture")
    parser.add_argument("--recording-relay", action="store_true",
                        help="opt in to bounded encoded pipe relay and separate recording muxer")
    parser.add_argument("--no-controller", action="store_true")
    parser.add_argument("--no-audio", action="store_true")
    parser.add_argument("--allow-idle-sleep",action="store_true")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--video", default="UGREEN 15389")
    parser.add_argument("--audio", default="UGREEN 15389")
    parser.add_argument("--audio-latency", type=float, default=.05)
    parser.add_argument("--encoder", choices=("libx264", "h264_videotoolbox"), default="h264_videotoolbox")
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--stop", action="store_true")
    args = parser.parse_args()
    if args.status or args.stop:
        with BridgeClient(args.socket) as client:
            if args.stop:
                client.request("stop")
            else:
                print(__import__("json").dumps(client.status(), indent=2))
        return
    if any(not math.isfinite(n) or n <= 0 for n in (args.seconds, args.max_gib)) or not 0 <= args.min_free_gib < float("inf"):
        parser.error("invalid recording duration or storage limit")
    if not math.isfinite(args.lease_seconds) or not .1 <= args.lease_seconds <= 1:
        parser.error("lease must be between .1 and 1 seconds")
    if not math.isfinite(args.observation_max_age) or not 0 < args.observation_max_age <= .5:
        parser.error("maximum observation age must be >0 and <=.5 seconds")
    config = CaptureConfig(video_device=args.video, audio_device=None if args.no_audio else args.audio,
                           encoder=args.encoder, synthetic=args.synthetic, fragmented=True,
                           segment_seconds=args.segment_seconds, audio_latency=args.audio_latency,
                           recording_relay=args.recording_relay, retain_recent_frames=args.retain_recent_frames,
                           paired_logs=args.paired_logs)
    host = None if args.synthetic or args.no_controller else args.host
    with Session(root=args.root, config=config, controller_host=host,
                 prevent_idle_sleep=False if args.allow_idle_sleep else None) as session:
        serve(args.socket, session, seconds=args.seconds, max_bytes=int(args.max_gib*1024**3),
              min_free_bytes=int(args.min_free_gib*1024**3), lease_seconds=args.lease_seconds,
              observation_max_age_seconds=args.observation_max_age)


if __name__ == "__main__":
    main()

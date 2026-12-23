"""Record observations and controller sends on one host timeline.

    python3 -m mac.session devices
    python3 -m mac.session record --seconds 10
    python3 -m mac.session record --synthetic --seconds 2 --encoder libx264
"""

import argparse
from contextlib import ExitStack
from dataclasses import asdict
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import platform
import time
import tempfile
import uuid

from .capture import Capture, CaptureConfig, list_devices
from .event_log import EventLog, PairedEventLog
from .experiment_store import exclusive_lock
from .pico_pad import open_pad
from .keep_awake import keep_awake
from .storage import recording_root


def hardware_lock_path():
    return Path(tempfile.gettempdir()) / f"switch2ai-hardware-{os.getuid()}.lock"


class Session:
    def __init__(self, *, root="runs", config=None, controller_host=None, prevent_idle_sleep=None,
                 hardware_lock_fd=None):
        self.config = config or CaptureConfig()
        self.controller_host = None if self.config.synthetic else controller_host
        self.prevent_idle_sleep = not self.config.synthetic if prevent_idle_sleep is None else prevent_idle_sleep
        self._hardware_lock_fd = hardware_lock_fd
        name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
        self.directory = recording_root(root, synthetic=self.config.synthetic) / name
        self.capture = None
        self.pad = None
        self.events = None
        self._manifest = None
        self._resources = ExitStack()

    def _save_manifest(self):
        path = self.directory / "session.json"
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self._manifest, ensure_ascii=False, indent=2) + "\n")
        temporary.replace(path)

    def __enter__(self):
        self.directory.mkdir(parents=True, exist_ok=False)
        if self.config.paired_logs:
            self.events = PairedEventLog(self.directory)
        else:
            self.events = EventLog(self.directory / "events.jsonl", async_write=True)
        self._manifest = {
            "schema_version": 1, "created_utc": datetime.now(timezone.utc).isoformat(),
            "source": "synthetic" if self.config.synthetic else "hardware",
            "capture": asdict(self.config), "controller_host": self.controller_host,
            "controller_delivery": "pico_receipt_not_switch_delivery" if self.controller_host and self.controller_host.startswith("uart:") else "unacknowledged_udp",
            "python": platform.python_version(), "process_architecture": platform.machine(),
            "idle_sleep_inhibition_started": False,
            "pico_firmware_identity_verified": False,
            "status": "starting", "clock_monotonic_origin_ns": self.events.origin_ns,
            "timestamp_notes": "Video source_pts_s is FFmpeg filter PTS; native audio PTS is relative to its first ADC sample. capture_monotonic_ns uses macOS device host clocks; received/send times use host monotonic. Neither proves Switch input delivery or measures physical HDMI latency/synchronization.",
        }
        self._save_manifest()
        try:
            if not self.config.synthetic or self.controller_host is not None:
                if self._hardware_lock_fd is None:
                    self._resources.enter_context(exclusive_lock(hardware_lock_path()))
                else:
                    descriptor = os.fstat(self._hardware_lock_fd)
                    target = hardware_lock_path().stat()
                    if (descriptor.st_dev, descriptor.st_ino) != (target.st_dev, target.st_ino):
                        raise ValueError("expected the station's inherited hardware lock")
                    fcntl.flock(self._hardware_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._manifest["idle_sleep_inhibition_started"] = self._resources.enter_context(
                keep_awake(enabled=self.prevent_idle_sleep,events=self.events))
            if self.controller_host is not None:
                self.pad = open_pad(self.controller_host, events=self.events)
            self.capture = Capture(self.directory, self.config, self.events)
            self.capture.start()
            self._manifest["status"] = "recording"
            self._save_manifest()
            return self
        except BaseException as error:
            self.__exit__(type(error), error, error.__traceback__)
            raise

    def observe(self, after_index=None, timeout=10):
        return self.capture.frame(after_index, timeout)

    def observe_recording(self, after_index=None, timeout=10):
        return self.capture.recording_frame(after_index, timeout)

    def audio(self, after_index=None, timeout=10):
        return self.capture.audio(after_index, timeout)

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return self._finish(exc_type, exc_value, traceback)
        finally:
            self._resources.close()

    def _finish(self, exc_type, exc_value, traceback):
        failures = []
        try:
            if self.pad is not None:
                # Best effort: a successful UDP send still has no delivery ACK.
                for index in range(3):
                    if index:
                        time.sleep(0.02)
                    try:
                        self.pad.send()
                    except Exception as error:
                        failures.append(str(error))
                # After a caught UART failure, emergency neutrals are unacknowledged.
                if not failures and getattr(self.pad, "failed", False) is True:
                    failures.append("UART session failed before cleanup; release unacknowledged")

            # A serial driver can block while restoring settings or closing the
            # port. Finalize media and the release log first while we still own
            # the hardware lock, and record which phase remains incomplete.
            if self.capture is not None:
                try:
                    self.capture.close()
                except Exception as error:
                    failures.append(str(error))
            try:
                self.events.close()
            except Exception as error:
                failures.append(str(error))
                if self.config.paired_logs and self.capture is not None:
                    try:
                        self.capture._save_recording_index(True, error)
                    except Exception as index_error:
                        failures.append(str(index_error))
            self._manifest.update(
                frames=0 if self.capture is None else self.capture.frames_received,
                audio_blocks=0 if self.capture is None else self.capture.audio_blocks_received,
                audio_quality=None if self.capture is None else self.capture.audio_quality,
                video_quality=None if self.capture is None else self.capture.video_quality,
                cleanup_errors=failures,
                event_log_quality=self.events.diagnostics(),
            )
            if exc_value is not None:
                self._manifest["error"] = str(exc_value)
            if self.pad is not None:
                self._manifest["status"] = "finalizing_controller"
                try:
                    self._save_manifest()
                except OSError as error:
                    failures.append(str(error))
        finally:
            if self.pad is not None:
                try:
                    self.pad.__exit__(exc_type, exc_value, traceback)
                except Exception as error:
                    failures.append(str(error))
        self._manifest.update(
            status="failed" if exc_type or failures else "completed",
            ended_utc=datetime.now(timezone.utc).isoformat(),
        )
        self._save_manifest()
        if failures and exc_type is None:
            raise RuntimeError("; ".join(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("devices")
    record = commands.add_parser("record")
    record.add_argument("--seconds", type=float, default=10)
    record.add_argument("--root", default="runs")
    record.add_argument("--video", default="UGREEN 15389")
    record.add_argument("--audio", default="UGREEN 15389")
    record.add_argument("--no-audio", action="store_true")
    record.add_argument("--synthetic", action="store_true")
    record.add_argument("--encoder", choices=("h264_videotoolbox", "libx264"), default="h264_videotoolbox")
    record.add_argument("--host", help="also open a PicoPad and log sends; no gameplay commands are issued")
    args = parser.parse_args()
    if args.command == "devices":
        print(json.dumps(list_devices(), ensure_ascii=False, indent=2))
        return
    if not math.isfinite(args.seconds) or args.seconds <= 0:
        parser.error("--seconds must be finite and positive")
    config = CaptureConfig(video_device=args.video,
                           audio_device=None if args.no_audio else args.audio,
                           synthetic=args.synthetic, encoder=args.encoder)
    with Session(root=args.root, config=config, controller_host=args.host) as session:
        print("Recording:", session.directory, flush=True)
        frame = session.observe(timeout=20)
        frame.save_png(session.directory / "first.png")
        if not args.no_audio:
            audio = session.audio()
            print("Audio:", audio.sample_rate, "Hz", audio.channels, "channels", flush=True)
        end = time.monotonic() + args.seconds
        while time.monotonic() < end:
            frame = session.observe(after_index=frame.index, timeout=5)
        frame.save_png(session.directory / "last.png")
    print("Saved:", session.directory / "media.mp4", flush=True)
    print("Frames:", session.capture.frames_received,
          "audio blocks:", session.capture.audio_blocks_received, flush=True)


if __name__ == "__main__":
    main()

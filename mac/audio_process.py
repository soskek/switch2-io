"""Isolate the native audio callback and WAV writer from the video process GIL."""

import json
from pathlib import Path
import struct
import subprocess
import sys
import threading
import time

from .audio import AudioBlock


def read_message(stream):
    def exact(size):
        data = bytearray()
        while len(data) < size:
            block = stream.read(size-len(data))
            if not block:
                raise EOFError("audio worker pipe closed")
            data.extend(block)
        return bytes(data)
    size = struct.unpack("!I", exact(4))[0]
    if not 0 < size <= 65536:
        raise ValueError("invalid audio worker header")
    value = json.loads(exact(size))
    payload_size = value.pop("payload_bytes", 0)
    if type(payload_size) is not int or not 0 <= payload_size <= 4*1024**2:
        raise ValueError("invalid audio worker payload")
    return value, exact(payload_size)


class NativeAudioProcess:
    recording_backend = "isolated_portaudio_process"

    def __init__(self, path, device_name, publish, events, *, segment_seconds=None, latency=.05,
                 _command=None):
        self.path, self.device_name = Path(path), device_name
        self.publish, self.events = publish, events
        self.segment_seconds, self.requested_latency = segment_seconds, latency
        self.actual_latency = self.first_capture_ns = self.callback_frames_min = None
        self.samples = self.gaps = self.status_errors = self.callback_frames_max = 0
        self._command = _command or [sys.executable, "-m", "mac.audio_worker"]
        self._process = self._thread = self._stderr = None
        self._error = None
        self._ready, self._done = threading.Event(), threading.Event()
        self._last_block_ns = self._started_ns = None
        self._closing = False
        self.max_write_duration_ns = self.max_publish_duration_ns = 0
        self.slowest_write_block = self.slowest_publish_block = None
        self.max_finalize_duration_ns = 0
        self.slowest_finalize_segment = None
        self.published_samples = self.pending_write_blocks = 0
        self._receive_phase = 'not_started'
        self._finished_received = False
        self._wav_io = self._wav_io_at_error = None
        self._startup_worker = {}
        self._ready_message_ns = self._first_block_received_ns = None
        self._worker_final_error = self._receive_error = None
        self._publication_error = None
        self.failed_or_suppressed_events = 0
        self.failed_or_suppressed_blocks = self.failed_or_suppressed_samples = 0

    def _stats(self, stats):
        for name in ("samples", "gaps", "status_errors", "actual_latency", "first_capture_ns",
                     "callback_frames_min", "callback_frames_max"):
            setattr(self, name, stats[name])
        for name in ("max_write_duration_ns", "slowest_write_block",
                     "max_finalize_duration_ns", "slowest_finalize_segment",
                     "published_samples", "pending_write_blocks"):
            if name in stats:
                setattr(self, name, stats[name])

    def timing_diagnostics(self):
        """Host elapsed intervals, not ADC continuity or a relaxed liveness check."""
        return dict(max_write_duration_ns=self.max_write_duration_ns,
                    slowest_write_block=self.slowest_write_block,
                    max_publish_duration_ns=self.max_publish_duration_ns,
                    slowest_publish_block=self.slowest_publish_block,
                    max_finalize_duration_ns=self.max_finalize_duration_ns,
                    slowest_finalize_segment=self.slowest_finalize_segment,
                    published_samples=self.published_samples,
                    pending_write_blocks=self.pending_write_blocks,
                    receive_phase=self._receive_phase,
                    finished_received=self._finished_received,
                    worker_pid=getattr(self._process, 'pid', None),
                    wav_io=self._wav_io, wav_io_at_error=self._wav_io_at_error,
                    startup=dict(config_sent_ns=self._started_ns, worker_stamps=self._startup_worker,
                                 ready_received_ns=self._ready_message_ns,
                                 first_block_received_ns=self._first_block_received_ns),
                    worker_final_error=self._worker_final_error,
                    receive_error=self._receive_error,
                    worker_returncode=getattr(self._process, 'returncode', None),
                    publication_error=self._publication_error,
                    failed_or_suppressed_events=self.failed_or_suppressed_events,
                    failed_or_suppressed_blocks=self.failed_or_suppressed_blocks,
                    failed_or_suppressed_samples=self.failed_or_suppressed_samples)

    def _publication_failed(self, error):
        # Health fails immediately, but continue consuming worker IPC until its
        # final saved-sample statistics arrive during bounded close. Otherwise
        # a broken shared log also truncates our knowledge of the saved WAV.
        if self._publication_error is None:
            self._publication_error = str(error)
        if self._error is None:
            self._error = error

    def start(self):
        try:
            self._stderr = (self.path.parent/"audio-worker.log").open("xb")
            self._process = subprocess.Popen(self._command, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=self._stderr, bufsize=0)
            config = dict(path=str(self.path.resolve()), device_name=self.device_name,
                          segment_seconds=self.segment_seconds, latency=self.requested_latency)
            self._process.stdin.write(json.dumps(config).encode()+b"\n")
            self._started_ns = time.monotonic_ns()
            self._thread = threading.Thread(target=self._receive, daemon=True)
            self._thread.start()
            if not self._ready.wait(5):
                raise RuntimeError("音声workerの起動を確認できませんでした。")
            self.check()
            self.events("native_audio_worker_started", pid=self._process.pid,
                        backend=self.recording_backend)
            return self
        except BaseException:
            try:
                self.close()
            except Exception:
                pass
            raise

    def _receive(self):
        try:
            while True:
                self._receive_phase = 'waiting_for_worker_message'
                message, data = read_message(self._process.stdout)
                kind = message["kind"]
                if kind == "event":
                    self._receive_phase = 'publishing_worker_event'
                    if self._publication_error is None:
                        try:
                            self.events(message["event"], **message["fields"])
                        except Exception as error:
                            self._publication_failed(error)
                            self.failed_or_suppressed_events += 1
                    else:
                        self.failed_or_suppressed_events += 1
                elif kind == "block":
                    block = AudioBlock(pcm_s16le=data, **message["block"])
                    if len(data) != block.samples*block.channels*2:
                        raise ValueError("invalid worker PCM size")
                    self._stats(message["stats"])
                    self._last_block_ns = time.monotonic_ns()
                    if self._first_block_received_ns is None:
                        self._first_block_received_ns = self._last_block_ns
                    if self._publication_error is not None:
                        self.failed_or_suppressed_blocks += 1
                        self.failed_or_suppressed_samples += block.samples
                        continue
                    self._receive_phase = 'publishing_audio_block'
                    started = time.monotonic_ns()
                    try:
                        self.publish(block)
                    except Exception as error:
                        self._publication_failed(error)
                        self.failed_or_suppressed_blocks += 1
                        self.failed_or_suppressed_samples += block.samples
                    finally:
                        duration = time.monotonic_ns()-started
                        if duration > self.max_publish_duration_ns:
                            self.max_publish_duration_ns = duration
                            self.slowest_publish_block = block.index
                elif kind == "ready":
                    self._ready_message_ns = time.monotonic_ns()
                    self._startup_worker = message.get("startup_clock", {})
                    self._stats(message["stats"])
                    self._ready.set()
                elif kind == "finished":
                    self._wav_io = message.get("wav_io")
                    self._wav_io_at_error = message.get("wav_io_at_error")
                    self._startup_worker = message.get("startup_clock", self._startup_worker)
                    self._stats(message["stats"])
                    final_error = message["error"]
                    self._worker_final_error = str(final_error)[:512] if final_error else None
                    self._finished_received = True
                    self._receive_phase = 'finished'
                    if final_error and self._error is None:
                        self._error = RuntimeError(final_error)
                    elif not self._closing and self._error is None:
                        self._error = RuntimeError("音声workerが予期せず終了しました。")
                    return
                else:
                    raise ValueError("invalid audio worker message")
        except Exception as error:
            self._receive_phase = 'receive_failed'
            self._receive_error = f'{type(error).__name__}: {error}'[:512]
            if self._error is None:
                self._error = error
        finally:
            self._ready.set()
            self._done.set()

    def check(self):
        if self._error is not None:
            raise RuntimeError(f"音声取得失敗: {self._error}") from self._error
        if self._closing or self._started_ns is None:
            return
        if self._done.is_set() or self._process.poll() is not None:
            raise RuntimeError("音声workerが停止しました。")
        last = self._last_block_ns or self._started_ns
        limit = 500_000_000 if self._last_block_ns else 2_000_000_000
        if time.monotonic_ns()-last > limit:
            raise RuntimeError("音声workerからの更新が止まりました。 "
                               + json.dumps(self.timing_diagnostics()))

    def request_stop(self):
        """Signal producer EOF now; bounded process/IPC drain stays in close()."""
        self._closing = True
        if self._process is not None:
            try:
                self._process.stdin.close()  # EOF also releases the worker after parent death.
            except OSError:
                pass

    def close(self):
        self.request_stop()
        if self._process is not None:
            try:
                self._process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait(timeout=2)
                self._error = RuntimeError("音声workerを時間内に終了できませんでした。")
            if self._thread is not None:
                self._thread.join(timeout=2)
                if self._thread.is_alive():
                    self._error = RuntimeError("音声workerの読取処理を終了できませんでした。")
                else:
                    self._process.stdout.close()
                    self._thread = None
            if self._process.returncode and self._error is None:
                self._error = RuntimeError(f"音声worker終了コード: {self._process.returncode}")
        if self._stderr is not None:
            self._stderr.close()
            self._stderr = None
        self.check()

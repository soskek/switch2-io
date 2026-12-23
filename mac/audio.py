"""CoreAudio input through PortAudio, with a bounded callback-to-disk queue."""

from dataclasses import dataclass
import queue
import threading
import time
import wave

from .media_segments import WaveSegments


@dataclass(frozen=True)
class AudioBlock:
    index: int
    source_pts_s: float
    received_monotonic_ns: int
    samples: int
    pcm_s16le: bytes
    sample_rate: int = 48000
    channels: int = 2
    capture_monotonic_ns: int | None = None


class NativeAudio:
    def __init__(self, path, device_name, publish, events, *, segment_seconds=None, latency=.05):
        self.path, self.device_name = path, device_name
        self.publish, self.events = publish, events
        self._queue = queue.Queue(maxsize=200)
        self._disk_queue = queue.Queue(maxsize=200)
        self._disk_thread = None
        self._pending_writes = {}
        self._pending_lock = threading.Lock()
        self._error = None
        self._stream = None
        self._thread = None
        self.first_capture_ns = None
        self.samples = 0
        self.published_samples = 0
        self.gaps = 0
        self.status_errors = 0
        self._index = 0
        self.segment_seconds = segment_seconds
        self._started_ns = None
        self._last_callback_ns = None
        self.startup_clock = {}
        self.requested_latency = latency
        self.actual_latency = None
        self.callback_frames_min = None
        self.callback_frames_max = 0
        self.max_write_duration_ns = 0
        self.slowest_write_block = None

    def start(self):
        stamps = self.startup_clock
        stamps['import_start_ns'] = time.monotonic_ns()
        try:
            import sounddevice as sd
        except ImportError as error:
            raise RuntimeError("音声取得には uv sync --locked --python 3.12 が必要です。") from error
        stamps['enumerate_start_ns'] = time.monotonic_ns()
        matches = [i for i, d in enumerate(sd.query_devices())
                   if d["name"] == self.device_name and d["max_input_channels"] >= 2]
        if len(matches) != 1:
            raise ValueError(f"音声入力 {self.device_name!r} を一意に選べません。")
        stamps['stream_open_start_ns'] = time.monotonic_ns()
        self._stream = sd.RawInputStream(
            device=matches[0], samplerate=48000, channels=2, dtype="int16",
            blocksize=0, latency=self.requested_latency, callback=self._callback,
        )
        stamps['file_open_start_ns'] = time.monotonic_ns()
        if self.segment_seconds is not None:
            self._file = WaveSegments(self.path.parent, self.segment_seconds, self.events,
                                      async_finalize=True, startup_clock=stamps)
        else:
            self._file = wave.open(str(self.path), "wb")
            self._file.setparams((2, 2, 48000, 0, "NONE", "not compressed"))
        stamps['threads_start_ns'] = time.monotonic_ns()
        self._disk_thread = threading.Thread(target=self._write, daemon=True)
        self._disk_thread.start()
        self._thread = threading.Thread(target=self._process_blocks, daemon=True)
        self._thread.start()
        try:
            self._started_ns = time.monotonic_ns()
            stamps['stream_start_ns'] = self._started_ns
            self._stream.start()
            stamps['stream_started_ns'] = time.monotonic_ns()
            self.actual_latency = getattr(self._stream, "latency", None)
            self.events("native_audio_started", requested_latency_s=self.requested_latency,
                        actual_latency_s=self.actual_latency, blocksize=0)
        except BaseException:
            self.close()
            raise
        return self

    def _callback(self, data, frames, timing, status):
        # No disk I/O, JSON, waiting, or model inference on the audio callback.
        received = time.monotonic_ns()
        self._last_callback_ns = received
        self.callback_frames_min = frames if self.callback_frames_min is None else min(self.callback_frames_min, frames)
        self.callback_frames_max = max(self.callback_frames_max, frames)
        item = (self._index, bytes(data), frames, timing.inputBufferAdcTime,
                timing.currentTime, received, str(status))
        self._index += 1
        try:
            self._queue.put_nowait(item)
        except queue.Full:
            self._error = RuntimeError("音声記録キューがあふれました。録音は不完全です。")

    def _process_blocks(self):
        previous_end = None
        try:
            while True:
                item = self._queue.get()
                if item is None:
                    return
                index, data, frames, adc, current, received, status = item
                # Validate the macOS host-clock correspondence instead of silently
                # treating an arbitrary PortAudio stream clock as host monotonic.
                if abs(current - received / 1e9) > 1:
                    raise RuntimeError("CoreAudioとホストの時計が一致しません。")
                captured = round(adc * 1e9)
                if self.first_capture_ns is None:
                    self.first_capture_ns = captured
                gap = 0 if previous_end is None else adc - previous_end
                if abs(gap) > .002:
                    self.gaps += 1
                    self.events("audio_gap", audio_id=index, gap_s=gap)
                if status:
                    self.status_errors += 1
                    self.events("audio_status", audio_id=index, status=status)
                previous_end = adc + frames / 48000
                with self._pending_lock:
                    self._pending_writes[index] = time.monotonic()
                try:
                    self._disk_queue.put_nowait((index, data, frames, captured))
                except queue.Full:
                    with self._pending_lock:
                        del self._pending_writes[index]
                    raise RuntimeError('PCM disk queue is full; recording is incomplete')
                block = AudioBlock(index, (captured - self.first_capture_ns) / 1e9,
                                   received, frames, data, capture_monotonic_ns=captured)
                self.publish(block)
                self.published_samples += frames
        except Exception as error:
            if self._error is None:
                self._error = error

    def _write(self):
        try:
            while True:
                item = self._disk_queue.get()
                if item is None:
                    return
                index, data, frames, captured = item
                write_started_ns = time.monotonic_ns()
                if self.segment_seconds is not None:
                    self._file.write(data, captured)
                else:
                    self._file.writeframesraw(data)
                previous_samples = self.samples
                self.samples += frames
                if self.segment_seconds is None and self.samples//48000 != previous_samples//48000:
                    # Patch/flush WAV lengths once per second, keeping completed
                    # audio readable if the worker is forcibly terminated later.
                    self._file.writeframes(b"")
                write_duration_ns = time.monotonic_ns()-write_started_ns
                if write_duration_ns > self.max_write_duration_ns:
                    self.max_write_duration_ns = write_duration_ns
                    self.slowest_write_block = index
                with self._pending_lock:
                    del self._pending_writes[index]
        except Exception as error:
            if self._error is None:
                self._error = error

    def check(self):
        if self.segment_seconds is not None and hasattr(self, '_file'):
            self._file.check()
        with self._pending_lock:
            oldest = min(self._pending_writes.values(), default=None)
        if oldest is not None and time.monotonic()-oldest > 5 and self._error is None:
            self._error = RuntimeError('PCM disk write stalled for over five seconds')
        if self._stream is not None and self._started_ns is not None:
            last = self._last_callback_ns or self._started_ns
            limit = 2_000_000_000 if self._last_callback_ns is None else 500_000_000
            if time.monotonic_ns()-last > limit and self._error is None:
                self._error = RuntimeError("音声入力の更新が止まりました。")
        if self._error is not None:
            raise RuntimeError(f"音声取得失敗: {self._error}") from self._error

    def wav_io_diagnostics(self):
        writer = getattr(self, "_file", None)
        return writer.io_diagnostics() if isinstance(writer, WaveSegments) else None

    @property
    def pending_write_blocks(self):
        with self._pending_lock:
            return len(self._pending_writes)

    @property
    def max_finalize_duration_ns(self):
        return getattr(getattr(self, '_file', None), 'max_finalize_duration_ns', 0)

    @property
    def slowest_finalize_segment(self):
        return getattr(getattr(self, '_file', None), 'slowest_finalize_segment', None)

    def close(self):
        try:
            self.check()
        except RuntimeError:
            pass  # Preserve failure, but still stop/close/drain every resource.
        if self._stream is not None:
            try:
                self._stream.stop()
            except Exception as error:
                if self._error is None:
                    self._error = error
            try:
                self._stream.close()
            except Exception as error:
                if self._error is None:
                    self._error = error
            self._stream = None
        deadline = time.monotonic() + 5
        for name, channel in (('_thread', self._queue), ('_disk_thread', self._disk_queue)):
            thread = getattr(self, name)
            if thread is None:
                continue
            while thread.is_alive():
                remaining = deadline-time.monotonic()
                if remaining <= 0:
                    break
                try:
                    channel.put(None, timeout=min(.1, remaining))
                    break
                except queue.Full:
                    pass
            thread.join(timeout=max(0, deadline-time.monotonic()))
            if thread.is_alive():
                self._error = RuntimeError("音声記録を終了できませんでした。")
                self.check()  # Do not close a file a live writer still owns.
            setattr(self, name, None)
        if hasattr(self, '_file'):
            self._file.close()
        self.check()
        if self.samples != self.published_samples:
            raise RuntimeError('PCM publication and stored sample counts differ')
        if self.gaps or self.status_errors:
            raise RuntimeError(f"音声の欠落候補: gaps={self.gaps}, statuses={self.status_errors}")

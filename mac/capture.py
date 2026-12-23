"""Direct HDMI capture through FFmpeg/AVFoundation and optional CoreAudio.

Hardware audio uses PortAudio: FFmpeg's AVFoundation audio dropped samples in
real-device tests. Synthetic input still exercises FFmpeg's A/V pipe readers.
Readers continuously drain the pipes; observations retain only the latest block.
Source PTS and host receipt times are distinct clocks, recorded as such.
"""

from collections import deque
from contextlib import contextmanager, suppress
from dataclasses import dataclass
import io
import hashlib
import select
import stat
import math
import os
from pathlib import Path
import queue
import re
import shutil
import struct
import subprocess
import threading
import time
import zlib

from .audio import AudioBlock
from .audio_process import NativeAudioProcess
from .event_log import EventLog, PairedEventLog, PairedRawLog
from .experiment_store import atomic_json
from .media_segments import timestamp_warning_count, video_segments


def frame_metadata(line):
    """Extract every complete frame header, even when FFmpeg log calls interleave.

    showinfo and ashowinfo emit the header in one av_log call, then append
    checksums/side data with more calls. Prefixes and newlines are not records.
    """
    # Another av_log call can leave "Stream #0:0" immediately before "n:".
    # Do not require a word boundary or the filter prefix before the header.
    headers = list(re.finditer(r"n:\s*(\d+)\s+pts:\s*\S+\s+pts_time:\s*([\deE+.-]+)", line))
    result = []
    for number, header in enumerate(headers):
        fields = line[header.end():headers[number+1].start() if number+1<len(headers) else len(line)]
        samples = re.search(r"\bnb_samples:\s*(\d+)", fields)
        if samples:
            result.append(("audio",int(header[1]),float(header[2]),int(samples[1])))
        elif re.search(r"\bs:\d+x\d+\b", fields):
            result.append(("video",int(header[1]),float(header[2]),None))
        else:
            raise RuntimeError("FFmpegのフレーム時刻ヘッダが不完全です。ffmpeg.logを確認してください。")
    return result


def find_ffmpeg():
    explicit = os.getenv("SWITCH2AI_FFMPEG")
    if explicit:
        if not Path(explicit).is_file() or not os.access(explicit, os.X_OK):
            raise RuntimeError("SWITCH2AI_FFMPEGは実行可能なファイルを指定してください。")
        return explicit
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except ImportError:
        pass
    candidates = [
        "/opt/homebrew/bin/ffmpeg", "/usr/local/bin/ffmpeg", shutil.which("ffmpeg"),
    ]
    for candidate in candidates:
        if candidate and Path(candidate).is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    raise RuntimeError("FFmpegがありません。FFmpegをインストールしてください。")


def list_devices(ffmpeg=None):
    result = subprocess.run(
        [ffmpeg or find_ffmpeg(), "-hide_banner", "-f", "avfoundation",
         "-list_devices", "true", "-i", ""],
        capture_output=True, text=True, timeout=20,
    )
    # AVFoundation intentionally returns nonzero after printing this list.
    devices = {"video": [], "audio": []}
    kind = None
    for line in result.stderr.splitlines():
        if "AVFoundation video devices:" in line:
            kind = "video"
        elif "AVFoundation audio devices:" in line:
            kind = "audio"
        elif kind:
            match = re.search(r"\[(\d+)\] (.+)$", line)
            if match:
                devices[kind].append({"index": int(match[1]), "name": match[2]})
    if not devices["video"] and not devices["audio"]:
        raise RuntimeError("入力機器を列挙できません。\n" + result.stderr[-3000:])
    return devices


def _device_index(devices, name, kind):
    matches = [d["index"] for d in devices[kind] if d["name"] == name]
    if len(matches) != 1:
        raise ValueError(f"{kind}入力 {name!r} を一意に選べません。devicesで確認してください。")
    return matches[0]


def read_exact(stream, size):
    parts = bytearray()
    while len(parts) < size:
        block = stream.read(size - len(parts))
        if not block:
            if parts:
                raise EOFError(f"メディアが途中で終了しました: {len(parts)}/{size} bytes")
            return None
        parts.extend(block)
    return bytes(parts)


class _RelayError(RuntimeError):
    pass


class _EncodedPipeRelay:
    MAX_CHUNKS = 128
    MAX_BYTES = 8 * 1024 * 1024
    CHUNK_BYTES = 64 * 1024
    MAX_AGE_SECONDS = 5.0
    POLL_SECONDS = .02

    def __init__(self, source_fd, sink_fd):
        if source_fd == sink_fd:
            raise ValueError('distinct pipe FDs required')
        for fd in (source_fd, sink_fd):
            if not stat.S_ISFIFO(os.fstat(fd).st_mode):
                raise ValueError('relay accepts pipe FDs only; never a disk FD')
        # Ownership transfers only after validation; caller retains the opposite
        # pipe ends. No copy of an unbounded caller payload is ever accepted.
        self._source, self._sink = source_fd, sink_fd
        self._lock = threading.Lock()
        self._abort = threading.Event()
        self._error = None
        self._state = dict(bytes_read=0, bytes_written=0, chunks_read=0,
            chunks_written=0, pending_chunks=0, pending_bytes=0,
            max_pending_chunks=0, max_pending_bytes=0, max_age_seconds=0.,
            eof=False, completed=False, source_closed=False, sink_closed=False)
        self._read_hash, self._write_hash = hashlib.sha256(), hashlib.sha256()
        for fd in (source_fd, sink_fd):
            os.set_blocking(fd, False)
        self._thread = threading.Thread(target=self._pump, name='encoded-recording-relay', daemon=True)
        self._thread.start()

    def _fail(self, error):
        with self._lock:
            if self._error is None:
                self._error = str(error)
            self._state['completed'] = False

    def abort(self, reason='relay aborted'):
        self._fail(reason)
        self._abort.set()

    def diagnostics(self):
        with self._lock:
            return dict(self._state, error=self._error,
                read_sha256=self._read_hash.hexdigest(),
                written_sha256=self._write_hash.hexdigest(),
                worker_alive=self._thread.is_alive())

    def check(self):
        value = self.diagnostics()
        if value['error']:
            raise _RelayError(value['error'])
        return value

    def finish(self, timeout=5.):
        self._thread.join(timeout)
        if self._thread.is_alive():
            self.abort('relay finish timeout: undrained bytes')
            self._thread.join(1.)
        value = self.check()
        if not value['completed'] or value['worker_alive']:
            raise _RelayError('relay incomplete or worker remains alive')
        return value

    def _pump(self):
        queue = deque()  # (immutable bytes, enqueue monotonic time, partial offset)
        eof = False
        try:
            while not self._abort.is_set():
                now = time.monotonic()
                age = now - queue[0][1] if queue else 0.
                with self._lock:
                    self._state['max_age_seconds'] = max(self._state['max_age_seconds'], age)
                if age > self.MAX_AGE_SECONDS:
                    raise _RelayError('encoded pipe oldest age exceeded five seconds')
                if eof and not queue:
                    break
                readable, writable, _ = select.select(
                    [] if eof else [self._source], [self._sink] if queue else [], [], self.POLL_SECONDS)
                # Free a fully delivered chunk before considering a new chunk.
                if writable:
                    data, stamp, offset = queue[0]
                    try:
                        count = os.write(self._sink, memoryview(data)[offset:])
                    except BlockingIOError:
                        count = None
                    if count is not None:
                        if count <= 0 or count > len(data) - offset:
                            raise _RelayError('encoded pipe write made invalid progress')
                        with self._lock:
                            self._write_hash.update(memoryview(data)[offset:offset+count])
                            self._state['bytes_written'] += count
                        offset += count
                        if offset == len(data):
                            queue.popleft()
                            with self._lock:
                                self._state['chunks_written'] += 1
                                self._state['pending_chunks'] -= 1
                                self._state['pending_bytes'] -= len(data)
                        else:
                            queue[0] = data, stamp, offset
                if readable:
                    with self._lock:
                        pending_bytes = self._state['pending_bytes']
                    # Includes the full active partial chunk allocation. Failure
                    # closes producer pipe; no drop, retry, or silent backpressure.
                    if len(queue) >= self.MAX_CHUNKS or pending_bytes >= self.MAX_BYTES:
                        raise _RelayError('encoded pipe queue overflow')
                    try:
                        data = os.read(self._source, min(self.CHUNK_BYTES, self.MAX_BYTES-pending_bytes))
                    except BlockingIOError:
                        continue
                    if not data:
                        eof = True
                        with self._lock:
                            self._state['eof'] = True
                    else:
                        queue.append((data, time.monotonic(), 0))
                        with self._lock:
                            self._read_hash.update(data)
                            s = self._state
                            s['bytes_read'] += len(data)
                            s['chunks_read'] += 1
                            s['pending_chunks'] += 1
                            s['pending_bytes'] += len(data)
                            s['max_pending_chunks'] = max(s['max_pending_chunks'], s['pending_chunks'])
                            s['max_pending_bytes'] = max(s['max_pending_bytes'], s['pending_bytes'])
        except Exception as exc:
            self._fail(repr(exc))
        finally:
            # Closing a pipe has no userspace buffered flush. The separate muxer
            # must finish its own file flush/trailer and exit zero before success.
            for fd, key in ((self._source, 'source_closed'), (self._sink, 'sink_closed')):
                try:
                    os.close(fd)
                    with self._lock:
                        self._state[key] = True
                except OSError as exc:
                    self._fail('pipe close failed: ' + repr(exc))
            with self._lock:
                s = self._state
                s['completed'] = bool(self._error is None and eof and not queue and
                    s['bytes_read'] == s['bytes_written'] and s['source_closed'] and s['sink_closed'])


def _finish_recording_processes(source, sink, relay, timeout=5.):
    """Require clean relay, producer and muxer; terminate/reap both on failure.

    Call while source stdout/stderr and sink stderr are independently drained.
    A zero-byte clean stream is not media validation. This function does not
    publish any successful recording index or repair an interrupted recording.
    """
    deadline = time.monotonic() + timeout
    failure = None
    try:
        while True:
            state = relay.check()
            source_code, sink_code = source.poll(), sink.poll()
            # Do not interpret a pre-poll snapshot as a premature exit: the
            # sink can observe pipe EOF just before close telemetry publishes.
            # EPIPE/age/finish deadline still reject a consumer that exits early.
            if source_code not in (None, 0) or sink_code not in (None, 0):
                raise _RelayError(f'encoded process failed: source={source_code} sink={sink_code}')
            if source_code == sink_code == 0 and not state['worker_alive']:
                relay.finish()
                break
            if time.monotonic() >= deadline:
                raise _RelayError('encoded pipeline finish timeout')
            time.sleep(.01)
    except Exception as exc:
        failure = str(exc)
        relay.abort(failure)
    finally:
        if failure:
            cleanup_errors = []
            for process in (source, sink):
                try:
                    if process.poll() is None:
                        process.terminate()
                except Exception as exc:
                    cleanup_errors.append(repr(exc))
            for process in (source, sink):
                try:
                    try:
                        process.wait(timeout=1.)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=1.)
                except Exception as exc:
                    cleanup_errors.append(repr(exc))
            if cleanup_errors:
                failure += '; child cleanup failed: ' + '; '.join(cleanup_errors)
            try:
                relay.finish(1.)
            except _RelayError:
                pass
    result = dict(relay=relay.diagnostics(), source_returncode=source.poll(),
        sink_returncode=sink.poll(), children_reaped=source.poll() is not None and sink.poll() is not None)
    if failure or not result['children_reaped']:
        raise _RelayError(failure or 'encoded child remained alive')
    return result


class _PhaseTiming:
    """Bounded in-memory host spans; never writes logs or holds a lock over I/O."""
    MAX_RECENT = 16
    SLOW_NS = 100_000_000

    def __init__(self, phases, clock=None):
        self._clock = clock or time.monotonic_ns
        self._lock = threading.Lock()
        self._active = None
        self._summary = {name: dict(count=0, total_ns=0, maximum=None) for name in phases}
        self._recent = deque(maxlen=self.MAX_RECENT)

    @contextmanager
    def phase(self, name, frame_id):
        if name not in self._summary:
            raise ValueError('unknown timing phase')
        began = self._clock()
        span = dict(phase=name, frame_id=frame_id, start_ns=began)
        with self._lock:
            if self._active is not None:
                raise RuntimeError('timing phases must not overlap')
            self._active = dict(span)
        try:
            yield span
        except BaseException as error:
            span['error'] = type(error).__name__
            raise
        finally:
            ended = self._clock()
            span.update(end_ns=ended, duration_ns=ended-began)
            with self._lock:
                summary = self._summary[name]
                summary['count'] += 1
                summary['total_ns'] += span['duration_ns']
                if summary['maximum'] is None or span['duration_ns'] > summary['maximum']['duration_ns']:
                    summary['maximum'] = dict(span)
                if span['duration_ns'] >= self.SLOW_NS or 'error' in span:
                    self._recent.append(dict(span))
                self._active = None

    def snapshot(self):
        now = self._clock()
        with self._lock:
            active = None if self._active is None else dict(self._active)
            if active is not None:
                active['elapsed_ns'] = max(0, now-active['start_ns'])
            return dict(clock='host_monotonic_ns', active=active,
                        phases={name: dict(count=s['count'], total_ns=s['total_ns'],
                                          maximum=None if s['maximum'] is None else dict(s['maximum']))
                                for name, s in self._summary.items()},
                        recent_slow_or_failed=[dict(span) for span in self._recent],
                        recent_limit=self.MAX_RECENT, slow_threshold_ns=self.SLOW_NS)


@dataclass(frozen=True)
class Frame:
    index: int
    source_pts_s: float
    received_monotonic_ns: int
    width: int
    height: int
    rgb: bytes
    capture_monotonic_ns: int | None = None
    source_pts_gaps: int | None = None

    def save_png(self, path):
        def chunk(kind, data):
            return (struct.pack(">I", len(data)) + kind + data
                    + struct.pack(">I", zlib.crc32(kind + data) & 0xffffffff))

        stride = self.width * 3
        pixels = b"".join(b"\x00" + self.rgb[y:y + stride]
                          for y in range(0, len(self.rgb), stride))
        header = struct.pack(">IIBBBBB", self.width, self.height, 8, 2, 0, 0, 0)
        Path(path).write_bytes(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header)
                               + chunk(b"IDAT", zlib.compress(pixels, 1))
                               + chunk(b"IEND", b""))


@dataclass(frozen=True)
class CaptureConfig:
    video_device: str = "UGREEN 15389"
    audio_device: str | None = "UGREEN 15389"
    width: int = 1280
    height: int = 720
    fps: int = 60
    observation_width: int = 640
    observation_height: int = 360
    synthetic: bool = False
    encoder: str = "h264_videotoolbox"
    fragmented: bool = False
    segment_seconds: float | None = None
    audio_latency: float = .05
    recording_relay: bool = False
    retain_recent_frames: bool = False
    paired_logs: bool = False
    video_bitrate_kbps: int | None = None

    def __post_init__(self):
        if self.video_bitrate_kbps is not None and (
                type(self.video_bitrate_kbps) is not int or self.video_bitrate_kbps <= 0):
            raise ValueError("video_bitrate_kbps must be a positive integer")
        if type(self.paired_logs) is not bool or (self.paired_logs and self.segment_seconds is None):
            raise ValueError('paired_logs requires an explicit bool and segmented recording')
        if type(self.retain_recent_frames) is not bool:
            raise ValueError('retain_recent_frames must be an explicit boolean')
        if self.retain_recent_frames and (type(self.observation_width) is not int
                or type(self.observation_height) is not int
                or self.observation_width*self.observation_height*3 > 12*1024**2):
            raise ValueError('observation exceeds the recent frame buffer')
        if type(self.recording_relay) is not bool:
            raise ValueError('recording_relay must be an explicit boolean')
        if self.recording_relay and self.segment_seconds is None:
            raise ValueError('recording_relay requires segmented recording')
        if any(n <= 0 for n in (self.width, self.height, self.fps,
                               self.observation_width, self.observation_height)):
            raise ValueError("映像のサイズとfpsは正の整数にしてください。")
        if self.segment_seconds is not None and (not math.isfinite(self.segment_seconds)
                                                or not 1 <= self.segment_seconds <= 3600):
            raise ValueError("segment_seconds must be between 1 and 3600")
        if not math.isfinite(self.audio_latency) or not .001 <= self.audio_latency <= .25:
            raise ValueError("audio_latency must be between .001 and .25 seconds")


class Capture:
    def __init__(self, directory, config=None, events=None):
        self.directory = Path(directory)
        self.config = config or CaptureConfig()
        self.events = events or (lambda *args, **kwargs: None)
        self._condition = threading.Condition()
        self._video_meta = queue.Queue()
        self._audio_meta = queue.Queue()
        self._tail = deque(maxlen=25)
        self._recent_frames = None
        if self.config.retain_recent_frames:
            frame_bytes = self.config.observation_width*self.config.observation_height*3
            self._recent_frames = deque(maxlen=min(16, 12*1024**2 // frame_bytes))
        self._frame = None
        self._audio = None
        self._error = None
        self._video_eof = False
        self._audio_eof = False
        self._closing = False
        self._process = None
        self._threads = []
        self._native_audio = None
        self._video_start_s = None
        self._stderr_file = None
        self._recording_relay = None
        self._recording_muxer = None
        self._recording_log = None
        self._recording_pipeline_error = None
        self._hardware_audio = self.config.audio_device is not None and not self.config.synthetic
        self.audio_quality = None
        self.video_quality = {"source_pts_gaps": 0, "max_source_interval_s": 0.0,
                              "timestamp_warnings": 0}
        self._video_timing = _PhaseTiming(('rgb_read', 'metadata_wait', 'frame_prepare',
                                          'frame_event_submit', 'frame_publish'))
        self.frames_received = 0
        self.audio_blocks_received = 0

    def start(self):
        cfg = self.config
        ffmpeg = find_ffmpeg()
        if cfg.segment_seconds is not None:
            (self.directory / "segments").mkdir(exist_ok=False)
        for name in ("media.mp4", "video.mp4", "audio.wav", "ffmpeg.log") + (("recording-muxer.log",) if cfg.recording_relay else ()):
            if (self.directory / name).exists():
                raise FileExistsError(self.directory / name)
        args = [ffmpeg, "-hide_banner", "-nostats", "-loglevel", "info", "-n"]
        video_map, audio_map = "0:v:0", "0:a:0"
        if cfg.synthetic:
            source = f"testsrc2=size={cfg.width}x{cfg.height}:rate={cfg.fps}"
            if cfg.audio_device is not None:
                # Pace both streams through the same input, including when
                # closing just as a new video segment starts.
                source += "[out0];sine=frequency=440:sample_rate=48000[out1]"
            args += ["-re", "-f", "lavfi", "-i", source]
        else:
            devices = list_devices(ffmpeg)
            video = _device_index(devices, cfg.video_device, "video")
            # Resolve names to indices: never fall back to a built-in camera/mic.
            args += ["-f", "avfoundation", "-framerate", str(cfg.fps),
                     "-video_size", f"{cfg.width}x{cfg.height}",
                     "-pixel_format", "uyvy422", "-i", f"{video}:none"]
        args += ["-map", video_map, "-an", "-vf",
                 f"scale={cfg.observation_width}:{cfg.observation_height},format=rgb24,showinfo",
                 "-c:v", "rawvideo", "-threads:v", "1", "-pix_fmt", "rgb24",
                 "-fps_mode", "passthrough", "-enc_time_base:v", "filter", "-f", "rawvideo", "pipe:1"]
        audio_read = audio_write = None
        if cfg.audio_device is not None and not self._hardware_audio:
            audio_read, audio_write = os.pipe()
            args += ["-map", audio_map, "-vn", "-af",
                     "aformat=sample_fmts=s16:sample_rates=48000:channel_layouts=stereo,ashowinfo",
                     "-c:a", "pcm_s16le", "-ar", "48000", "-ac", "2",
                     "-f", "s16le", f"pipe:{audio_write}"]
        args += ["-map", video_map]
        if cfg.audio_device is not None and not self._hardware_audio:
            args += ["-map", audio_map]
        bitrate = "6M" if cfg.video_bitrate_kbps is None else f"{cfg.video_bitrate_kbps}k"
        args += ["-c:v", cfg.encoder, "-b:v", bitrate, "-pix_fmt", "yuv420p",
                 "-fps_mode", "passthrough", "-enc_time_base:v", "filter"]
        if cfg.encoder == "libx264":
            args += ["-preset", "ultrafast", "-tune", "zerolatency"]
        if cfg.audio_device is not None and not self._hardware_audio:
            args += ["-c:a", "aac", "-ar", "48000", "-ac", "2"]
        if cfg.fragmented or cfg.segment_seconds is not None:
            args += ["-g", str(cfg.fps), "-bf", "0", "-flush_packets", "1"]
        flags = ("+frag_keyframe+empty_moov+default_base_moof" if cfg.fragmented else "+faststart")
        if cfg.segment_seconds is not None:
            kind = "video" if self._hardware_audio else "media"
            segments = self.directory / "segments"
            output_args = ["-f", "segment", "-segment_time", str(cfg.segment_seconds),
                     "-segment_time_delta", str(.5/cfg.fps),
                     "-segment_format", "mp4", "-segment_format_options", f"movflags={flags}",
                     "-reset_timestamps", "1", "-segment_list_type", "csv", "-segment_list",
                     str(segments / f"{kind}.csv"), str(segments / f"{kind}-%06d.mp4")]
        else:
            output_args = ["-movflags", flags,
                     str(self.directory / ("video.mp4" if self._hardware_audio else "media.mp4"))]
        recording_write = None
        startup_log_error = None
        try:
            if cfg.recording_relay and isinstance(self.events, EventLog):
                readiness = dict(start_ns=time.monotonic_ns(), status='waiting')
                self.video_quality['startup_log_readiness'] = readiness
                try:
                    readiness.update(self.events.wait_until_flushed(), status='passed')
                except BaseException as error:
                    startup_log_error = error
                    readiness.update(end_ns=time.monotonic_ns(), status='failed', error=str(error))
                    raise
            if cfg.paired_logs:
                if not isinstance(self.events, PairedEventLog):
                    raise ValueError('paired capture requires a session-owned paired journal')
                self._stderr_file = PairedRawLog(self.events)
            else:
                self._stderr_file = EventLog(self.directory / 'ffmpeg.log',
                                             async_write=True, raw_text=True)
            if self._hardware_audio:
                audio_path = self.directory / ("segments/audio.wav" if cfg.segment_seconds is not None else "audio.wav")
                self._native_audio = NativeAudioProcess(audio_path, cfg.audio_device,
                                                 self._publish_audio, self.events,
                                                 segment_seconds=cfg.segment_seconds, latency=cfg.audio_latency)
                self._native_audio.start()
            if cfg.recording_relay:
                recording_write = self._start_recording_sink(ffmpeg, output_args)
                args += ["-movflags", "+frag_keyframe+empty_moov+default_base_moof",
                         "-f", "mp4", f"pipe:{recording_write}"]
            else:
                args += output_args
            self._process = subprocess.Popen(
                args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, bufsize=0,
                pass_fds=tuple(fd for fd in (audio_write, recording_write) if fd is not None),
            )
        except BaseException as error:
            if cfg.recording_relay:
                self._recording_pipeline_error = str(error)
                self._abort_recording_start()
            if audio_read is not None:
                os.close(audio_read)
            if self._native_audio is not None:
                with suppress(Exception):
                    self._native_audio.close()
                self.audio_quality = self._native_audio_quality()
            if self._stderr_file is not None:
                if cfg.recording_relay:
                    with suppress(Exception):
                        self._stderr_file.close()
                else:
                    self._stderr_file.close()
            if cfg.recording_relay:
                self._save_recording_index(True, startup_log_error)
            raise
        finally:
            if audio_write is not None:
                os.close(audio_write)
            if recording_write is not None:
                os.close(recording_write)
        try:
            if not cfg.recording_relay:
                self.events("capture_started", command=args, source="synthetic" if cfg.synthetic else "hardware")
            workers = [(self._read_stderr, ()), (self._read_video, ())]
            if audio_read is not None:
                workers.append((self._read_audio, (os.fdopen(audio_read, "rb", buffering=0),)))
            for target, arguments in workers:
                thread = threading.Thread(target=self._guard, args=(target, arguments), daemon=True)
                thread.start()
                self._threads.append(thread)
            if cfg.recording_relay:
                self.events("capture_started", command=args, source="synthetic" if cfg.synthetic else "hardware")
        except BaseException as error:
            if cfg.recording_relay:
                self._error = self._error or error
                self._recording_pipeline_error = str(error)
            with suppress(Exception):
                self.close()
            raise
        return self

    def _start_recording_sink(self, ffmpeg, output_args):
        # Only pipes are owned by the relay; the separate muxer owns disk I/O.
        owned = set()
        try:
            source_read, source_write = os.pipe()
            owned.update((source_read, source_write))
            sink_read, sink_write = os.pipe()
            owned.update((sink_read, sink_write))
            self._recording_log = EventLog(self.directory / 'recording-muxer.log',
                                          async_write=True, raw_text=True)
            command = [ffmpeg, '-hide_banner', '-nostats', '-loglevel', 'info',
                       '-n', '-nostdin', '-xerror', '-i', f'pipe:{sink_read}',
                       '-map', '0:v:0', '-c:v', 'copy']
            if self.config.synthetic and self.config.audio_device is not None:
                command += ['-map', '0:a:0', '-c:a', 'copy']
            command += output_args
            self._recording_muxer = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                pass_fds=(sink_read,), bufsize=0)
            os.close(sink_read)
            owned.remove(sink_read)
            self._recording_relay = _EncodedPipeRelay(source_read, sink_write)
            owned.difference_update((source_read, sink_write))
            thread = threading.Thread(target=self._guard,
                args=(self._read_recording_stderr, ()), daemon=True)
            thread.start()
            self._threads.append(thread)
            self.events('recording_relay_started', command=command,
                        muxer_pid=self._recording_muxer.pid,
                        max_chunks=128, max_bytes=8*1024**2, chunk_bytes=65536,
                        oldest_limit_s=5)
            owned.remove(source_write)
            return source_write
        finally:
            for fd in owned:
                with suppress(OSError):
                    os.close(fd)

    def _abort_recording_start(self):
        if self._recording_relay is not None:
            self._recording_relay.abort(self._recording_pipeline_error or 'capture start failed')
        if self._recording_muxer is not None:
            try:
                if self._recording_muxer.poll() is None:
                    self._recording_muxer.terminate()
                try:
                    self._recording_muxer.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    self._recording_muxer.kill()
                    self._recording_muxer.wait(timeout=1)
            except Exception as error:
                self._recording_pipeline_error += '; muxer cleanup: ' + str(error)
            if self._recording_muxer.stderr is not None:
                try:
                    self._recording_muxer.stderr.close()
                except Exception as error:
                    self._recording_pipeline_error += '; muxer stream close: ' + str(error)
        if self._recording_relay is not None:
            with suppress(Exception):
                self._recording_relay.finish(1)
        for thread in self._threads:
            thread.join(timeout=1)
        if self._recording_log is not None:
            with suppress(Exception):
                self._recording_log.close()

    def _read_recording_stderr(self):
        reader = io.BufferedReader(self._recording_muxer.stderr)
        try:
            for raw in reader:
                line = raw.decode('utf-8', errors='replace')
                self._recording_log.write(line)
                warnings = timestamp_warning_count(line)
                if warnings:
                    self.video_quality['timestamp_warnings'] += warnings
                    raise RuntimeError('recording muxer corrected source timestamps')
        finally:
            reader.close()

    def _recording_diagnostics(self):
        return dict(enabled=True,
            relay=None if self._recording_relay is None else self._recording_relay.diagnostics(),
            muxer_pid=None if self._recording_muxer is None else self._recording_muxer.pid,
            muxer_returncode=None if self._recording_muxer is None else self._recording_muxer.poll(),
            source_pid=None if self._process is None else self._process.pid,
            source_returncode=None if self._process is None else self._process.poll(),
            muxer_log=None if self._recording_log is None else self._recording_log.diagnostics(),
            error=self._recording_pipeline_error)

    def _check_recording(self):
        if not self.config.recording_relay:
            return
        if self._recording_pipeline_error:
            raise RuntimeError(self._recording_pipeline_error)
        if self._recording_relay is not None:
            self._recording_relay.check()
        if self._recording_log is not None:
            self._recording_log.check()
        if not self._closing:
            for process in (self._process, self._recording_muxer):
                if process is not None and process.poll() is not None:
                    raise RuntimeError('recording source or muxer exited unexpectedly')

    def _save_recording_index(self, failed, event_failure=None):
        if self.config.segment_seconds is None:
            return
        if self.config.recording_relay:
            self.video_quality['recording_relay'] = self._recording_diagnostics()
        atomic_json(self.directory / "recording.json", dict(
            schema_version=1, layout="continuous_segments",
            segment_seconds=self.config.segment_seconds,
            video_host_origin_ns=None if self._video_start_s is None else round(self._video_start_s*1e9),
            video=video_segments(self.directory / "segments", synthetic=not self._hardware_audio),
            audio_index="segments/audio.jsonl" if self._hardware_audio else None,
            quality_status="failed" if failed else "passed",
            event_log_error=None if event_failure is None else str(event_failure),
            audio_quality=self.audio_quality, video_quality=self.video_quality,
            note="Video files reset PTS; CSV gives global source times. Native audio is separate WAV. Device host clocks are not physical A/V calibration."))

    def _guard(self, target, args):
        try:
            target(*args)
        except Exception as error:
            with self._condition:
                if (not self._closing or self.config.recording_relay) and self._error is None:
                    self._error = error
                self._condition.notify_all()

    def _read_stderr(self):
        reader = io.BufferedReader(self._process.stderr)
        try:
            # Popen keeps RGB unbuffered, but FileIO.readline reads stderr a
            # byte at a time. Buffer this pipe only: complete metadata lines
            # are returned immediately without waiting for the buffer to fill.
            for raw in reader:
                line = raw.decode("utf-8", errors="replace")
                self._stderr_file.write(line)  # Keep the original evidence, including metadata.
                warnings = timestamp_warning_count(line)
                if warnings:
                    self.video_quality["timestamp_warnings"] += warnings
                    self.events("video_timestamp_warning", count=warnings)
                    raise RuntimeError("FFmpegが映像時刻を補正しました。元ログを保持して取得を停止します。")
                start = re.search(r"Duration: N/A, start: ([\d.]+)", line)
                if start and not self.config.synthetic and self._video_start_s is None:
                    self._video_start_s = float(start[1])
                    if abs(self._video_start_s - time.monotonic()) > 30:
                        raise RuntimeError("AVFoundationとホストの時計が一致しません。")
                    self.events("video_clock", first_capture_monotonic_ns=round(self._video_start_s * 1e9))
                metadata = frame_metadata(line)
                for kind, index, pts, samples in metadata:
                    if kind == "audio":
                        self._audio_meta.put((index,pts,samples))
                    else:
                        self._video_meta.put((index,pts))
                if not metadata:
                    self._tail.append(line.rstrip())
        finally:
            reader.close()
            self._video_meta.put(None)
            self._audio_meta.put(None)

    def _read_video(self):
        cfg = self.config
        previous_pts = None
        try:
            while True:
                with self._video_timing.phase('rgb_read', self.frames_received) as span:
                    data = read_exact(self._process.stdout, cfg.observation_width * cfg.observation_height * 3)
                    if data is None:
                        span['result'] = 'eof'
                if data is None:
                    return
                received = time.monotonic_ns()
                with self._video_timing.phase('metadata_wait', self.frames_received):
                    meta = self._video_meta.get(timeout=5)
                with self._video_timing.phase('frame_prepare', self.frames_received):
                    if meta is None:
                        raise RuntimeError("映像のPTS情報を取得できませんでした。")
                    index, pts = meta
                    if index != self.frames_received:
                        raise RuntimeError("映像のPTS番号が連続していません。ffmpeg.logを確認してください。")
                    if previous_pts is not None:
                        interval = pts - previous_pts
                        self.video_quality["max_source_interval_s"] = max(
                            self.video_quality["max_source_interval_s"], interval)
                        if interval > 1.5 / cfg.fps:
                            self.video_quality["source_pts_gaps"] += 1
                            self.events("video_gap", frame_id=index, source_interval_s=interval)
                    previous_pts = pts
                    captured = (None if self._video_start_s is None
                                else round((self._video_start_s + pts) * 1e9))
                    frame = Frame(index, pts, received, cfg.observation_width, cfg.observation_height,
                                  data, captured, source_pts_gaps=self.video_quality["source_pts_gaps"])
                with self._video_timing.phase('frame_event_submit', index):
                    self.events("frame", frame_id=index, source_pts_s=pts, received_monotonic_ns=received,
                                capture_monotonic_ns=captured)
                with self._video_timing.phase('frame_publish', index):
                    with self._condition:
                        if self._recent_frames is not None:
                            self._recent_frames.append(frame)
                        self._frame = frame
                        self.frames_received += 1
                        self._condition.notify_all()
        finally:
            with self._condition:
                self._video_eof = True
                self._condition.notify_all()

    def _read_audio(self, stream):
        try:
            with stream:
                while True:
                    meta = self._audio_meta.get()
                    if meta is None:
                        return
                    index, pts, samples = meta
                    data = read_exact(stream, samples * 2 * 2)
                    if data is None:
                        return
                    received = time.monotonic_ns()
                    block = AudioBlock(index, pts, received, samples, data)
                    self._publish_audio(block)
        finally:
            with self._condition:
                self._audio_eof = True
                self._condition.notify_all()

    def _publish_audio(self, block):
        if block.index != self.audio_blocks_received:
            raise RuntimeError(f"音声のブロック番号が連続していません（期待{self.audio_blocks_received}、実際{block.index}）。取得ログを確認してください。")
        self.events("audio", audio_id=block.index, source_pts_s=block.source_pts_s,
                    samples=block.samples, received_monotonic_ns=block.received_monotonic_ns,
                    capture_monotonic_ns=block.capture_monotonic_ns)
        with self._condition:
            self._audio = block
            self.audio_blocks_received += 1
            self._condition.notify_all()

    def _native_audio_quality(self):
        native = self._native_audio
        quality = dict(samples=native.samples, gaps=native.gaps, status_errors=native.status_errors,
                       requested_latency_s=native.requested_latency, actual_latency_s=native.actual_latency,
                       callback_frames_min=getattr(native, 'callback_frames_min', None),
                       callback_frames_max=getattr(native, 'callback_frames_max', None),
                       recording_backend=getattr(native, 'recording_backend', 'in_process'))
        if hasattr(native, 'timing_diagnostics'):
            quality['timing_diagnostics'] = native.timing_diagnostics()
        return quality

    def quality_snapshot(self):
        """Current counters only; no claim that every source frame was captured."""
        audio = self._native_audio_quality() if self._native_audio is not None else self.audio_quality
        log_quality = self.events.diagnostics() if hasattr(self.events, 'diagnostics') else None
        video_log = self._stderr_file.diagnostics() if hasattr(self._stderr_file, 'diagnostics') else None
        if self.config.recording_relay:
            video_relay = dict(recording_relay=self._recording_diagnostics())
        else:
            video_relay = {}
        return dict(audio=None if audio is None else dict(audio),
                    video=dict(self.video_quality, timing_diagnostics=self._video_timing.snapshot(), **video_relay),
                    event_log=log_quality,
                    video_log=video_log,
                    source_frames_complete_verified=False)

    def _check_stream_locked(self, kind):
        self._check_recording()
        if hasattr(self.events, 'check'):
            self.events.check()
        if hasattr(self._stderr_file, 'check'):
            self._stderr_file.check()
        if self._native_audio is not None:
            self._native_audio.check()
        if self._error is not None:
            raise RuntimeError(f"キャプチャ読み取り失敗: {self._error}") from self._error
        eof = self._video_eof if kind == "video" else self._audio_eof
        if eof or self._closing:
            raise RuntimeError("キャプチャが終了しました。\n" + "\n".join(self._tail))

    def retained_frame(self, index):
        """Return a recently published native frame by exact index, without waiting."""
        if type(index) is not int or index < 0:
            raise ValueError('expected a nonnegative frame index')
        with self._condition:
            if self._recent_frames is None:
                raise RuntimeError('recent frame buffer is disabled')
            self._check_stream_locked("video")
            for frame in reversed(self._recent_frames):
                if frame.index == index:
                    stamp = frame.received_monotonic_ns if self.config.synthetic else frame.capture_monotonic_ns
                    if stamp is None or not 0 <= time.monotonic_ns() - stamp <= 250_000_000:
                        raise RuntimeError('retained frame outside capture clock')
                    return frame
            raise RuntimeError('requested frame unavailable in recent buffer')

    def _latest(self, kind, after_index, timeout, *, receive_clock=False, freshness_ns=500_000_000):
        deadline = time.monotonic() + timeout
        with self._condition:
            while True:
                self._check_stream_locked(kind)
                value = self._frame if kind == "video" else self._audio
                if value is not None and (after_index is None or value.index > after_index):
                    stamp = (value.received_monotonic_ns if receive_clock else
                             value.capture_monotonic_ns or value.received_monotonic_ns)
                    if time.monotonic_ns() - stamp < freshness_ns:
                        return value
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("キャプチャの入力待ちがタイムアウトしました。\n" + "\n".join(self._tail))
                self._condition.wait(remaining)

    def frame(self, after_index=None, timeout=10):
        return self._latest("video", after_index, timeout)

    def recording_frame(self, after_index=None, timeout=10):
        """Allow a recorder to drain delayed frames while the producer makes progress."""
        return self._latest("video", after_index, timeout, receive_clock=True, freshness_ns=2_000_000_000)

    def audio(self, after_index=None, timeout=10):
        if self.config.audio_device is None:
            raise RuntimeError("音声入力は無効です。")
        return self._latest("audio", after_index, timeout)

    def close(self):
        if self._process is None or self._closing:
            return
        if self.config.recording_relay and any(process is not None and process.poll() is not None
                for process in (self._process, self._recording_muxer)):
            self._error = self._error or RuntimeError('recording process exited before requested close')
        # Keep producing audio through a healthy source's final video frames.
        # A failed backend must instead stop adding PCM before slow video drain.
        try:
            self._check_recording()
            for backend in (self.events, self._stderr_file, self._native_audio):
                if hasattr(backend, 'check'):
                    backend.check()
        except Exception as error:
            self._error = self._error or error
        self._closing = True
        forced = False
        audio_failure = None
        log_failure = None
        event_failure = None
        audio_stop_requested = False
        shutdown = dict(audio_stop_mode='failed_before_video_wait' if self._error is not None
                        else 'healthy_after_video_wait')
        self.video_quality['shutdown'] = shutdown

        def stop_audio():
            nonlocal audio_failure, audio_stop_requested
            if (not audio_stop_requested and self._native_audio is not None
                    and hasattr(self._native_audio, 'request_stop')):
                audio_stop_requested = True
                shutdown['audio_stop_request_ns'] = time.monotonic_ns()
                try:
                    self._native_audio.request_stop()
                except Exception as error:
                    audio_failure = audio_failure or error
        try:
            if self._error is not None:
                stop_audio()
            if self._process.poll() is None:
                try:
                    shutdown['video_quit_request_ns'] = time.monotonic_ns()
                    self._process.stdin.write(b"q\n")
                    self._process.stdin.flush()
                except (BrokenPipeError, OSError):
                    pass
                try:
                    shutdown['video_wait_start_ns'] = time.monotonic_ns()
                    if self.config.recording_relay:
                        _finish_recording_processes(self._process, self._recording_muxer,
                                                    self._recording_relay, timeout=10)
                    else:
                        self._process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    forced = True
                    self._process.kill()
                    self._process.wait(timeout=5)
                except _RelayError as error:
                    self._recording_pipeline_error = str(error)
                    self._error = self._error or error
                finally:
                    shutdown['video_wait_end_ns'] = time.monotonic_ns()
            elif self.config.recording_relay:
                try:
                    _finish_recording_processes(self._process, self._recording_muxer,
                                                self._recording_relay, timeout=5)
                except _RelayError as error:
                    self._recording_pipeline_error = str(error)
                    self._error = self._error or error
            for thread in self._threads:
                thread.join(timeout=5)
                if self.config.recording_relay and thread.is_alive():
                    self._error = self._error or RuntimeError('recording reader did not stop')
            if self._frame is not None:
                shutdown["last_capture_monotonic_ns"] = self._frame.capture_monotonic_ns
            if self._native_audio is not None:
                stop_audio()
                try:
                    self._native_audio.close()
                except Exception as error:
                    audio_failure = error
                self.audio_quality = self._native_audio_quality()
                try:
                    self.events("audio_quality", **self.audio_quality)
                except Exception as error:
                    event_failure = error
            self.video_quality['timing_diagnostics'] = self._video_timing.snapshot()
            try:
                self.events("capture_stopped", returncode=self._process.returncode, forced=forced,
                            frames=self.frames_received, audio_blocks=self.audio_blocks_received,
                            video_quality=self.video_quality)
            except Exception as error:
                if event_failure is None:
                    event_failure = error
        finally:
            for stream in (self._process.stdin, self._process.stdout, self._process.stderr):
                try:
                    stream.close()
                except Exception as error:
                    if not self.config.recording_relay:
                        raise
                    self._error = self._error or error
            self.video_quality['timing_diagnostics'] = self._video_timing.snapshot()
            try:
                self._stderr_file.close()
            except Exception as error:
                log_failure = error
                if self._error is None:
                    self._error = error
            if self.config.recording_relay and self._recording_log is not None:
                try:
                    self._recording_log.close()
                except Exception as error:
                    log_failure = log_failure or error
                    self._error = self._error or error
                if self._recording_muxer is not None and self._recording_muxer.stderr is not None:
                    self._recording_muxer.stderr.close()
            if hasattr(self._stderr_file, 'diagnostics'):
                self.video_quality['stderr_log'] = self._stderr_file.diagnostics()
            with self._condition:
                self._condition.notify_all()
        self._save_recording_index(bool(audio_failure or event_failure or forced
            or self._process.returncode != 0 or self._error), event_failure)
        if audio_failure:
            raise audio_failure
        if log_failure:
            raise log_failure
        if event_failure:
            raise event_failure
        if forced or self._process.returncode != 0 or self._error is not None:
            raise RuntimeError("キャプチャを正常終了できませんでした。\n" + "\n".join(self._tail))
        if self.config.segment_seconds is None and self._hardware_audio:
            self._mux_audio()

    def _mux_audio(self):
        first_audio = self._native_audio.first_capture_ns
        if first_audio is None or self._video_start_s is None or not self.frames_received:
            raise RuntimeError("映像・音声の開始時刻を取得できず、結合できません。")
        offset = self._video_start_s - first_audio / 1e9
        args = [find_ffmpeg(), "-hide_banner", "-loglevel", "error", "-n",
                "-i", str(self.directory / "video.mp4")]
        # Audio starts first. Trim its lead-in using device host timestamps,
        # not Python pipe receipt time, which includes FFmpeg startup/buffering.
        args += (["-ss", f"{offset:.9f}"] if offset >= 0
                 else ["-itsoffset", f"{-offset:.9f}"])
        args += ["-i", str(self.directory / "audio.wav"), "-map", "0:v:0", "-map", "1:a:0",
                 "-c:v", "copy", "-c:a", "aac", "-shortest", "-movflags", "+faststart",
                 str(self.directory / "media.mp4")]
        result = subprocess.run(args, capture_output=True, text=True, timeout=120)
        self.events("audio_video_mux", audio_trim_lead_s=offset, returncode=result.returncode,
                    note="device host clocks; physical HDMI A/V synchronization not calibrated")
        if result.returncode:
            raise RuntimeError("映像・音声の結合に失敗しました。\n" + result.stderr[-2000:])
        (self.directory / "video.mp4").unlink()

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            self.close()
        except Exception:
            if exc_type is None:
                raise

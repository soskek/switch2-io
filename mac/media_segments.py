"""Continuous WAV rotation and timestamped video segment indexing."""

from collections import deque
import csv
import json
import math
import os
import queue
from pathlib import Path
import threading
import time
import wave

from .event_log import verify_paired_logs
from .experiment_store import atomic_json, read_json

WAV_BUFFER_BYTES = 1024*1024


class WaveSegments:
    def __init__(self, directory, seconds, events, *, async_finalize=False, startup_clock=None):
        self.directory = Path(directory)
        self.limit = round(seconds * 48000)
        self.events = events
        self.index = 0
        self.samples = 0
        self._file = None
        self._stream = None
        stamps = {} if startup_clock is None else startup_clock
        self._error = None
        self._closing = False
        self._pending = {}
        self._lock = threading.Lock()
        self._active_io = {}
        self._max_io = {}
        self._io_counts = {}
        self._recent_io = deque(maxlen=16)
        self._slots = threading.BoundedSemaphore(2)
        self._jobs = queue.Queue()
        self._finalizer = None
        self.max_finalize_duration_ns = 0
        self.slowest_finalize_segment = None
        stamps['journal_open_start_ns'] = time.monotonic_ns()
        self._journal = (self.directory / "audio.jsonl").open("x", buffering=1)
        stamps['journal_opened_ns'] = time.monotonic_ns()
        if async_finalize:
            stamps['finalizer_start_ns'] = time.monotonic_ns()
            try:
                self._finalizer = threading.Thread(target=self._finalize, daemon=True)
                self._finalizer.start()
            except BaseException:
                self._journal.close()
                raise
            stamps['finalizer_started_ns'] = time.monotonic_ns()

    def io_diagnostics(self):
        """Bounded host-clock spans. Sample offsets are local to the WAV part."""
        with self._lock:
            return dict(active=list(self._active_io.values()), maxima=dict(self._max_io),
                        counts=dict(self._io_counts), recent=list(self._recent_io))

    def _timed(self, phase, segment, first, end, operation, *args):
        span = dict(phase=phase, segment=segment, first_sample=first, end_sample=end,
                    start_ns=time.monotonic_ns())
        with self._lock:
            self._active_io[phase] = span
        failed = True
        try:
            result = operation(*args)
            failed = False
            return result
        finally:
            ended = time.monotonic_ns()
            duration = ended - span['start_ns']
            done = dict(span, end_ns=ended, duration_ns=duration, failed=failed)
            with self._lock:
                del self._active_io[phase]
                self._io_counts[phase] = self._io_counts.get(phase, 0) + 1
                previous = self._max_io.get(phase)
                if previous is None or duration > previous['duration_ns']:
                    self._max_io[phase] = done
                if failed or duration >= 100_000_000:
                    self._recent_io.append(done)

    def check(self):
        if self._error is not None:
            raise RuntimeError('WAV segment finalization failed') from self._error
        with self._lock:
            oldest = min(self._pending.values(), default=None)
        if oldest is not None and time.monotonic()-oldest > 5:
            raise RuntimeError('WAV segment finalization stalled for over five seconds')

    def _open(self, captured):
        self.path = self.directory / f"audio-{self.index:06d}.wav"
        # Coalesce small host PCM blocks. The existing once-per-second header
        # patch seeks flush this buffer; completion still flushes/fsyncs fully.
        self._stream = self.path.open("xb", buffering=WAV_BUFFER_BYTES)
        self._file = wave.open(self._stream, "wb")
        self._file.setparams((2, 2, 48000, 0, "NONE", "not compressed"))
        self.samples = 0
        self.first_capture_ns = captured

    def write(self, data, captured):
        self.check()
        if len(data) % 4:
            raise ValueError("PCM must contain whole stereo int16 samples")
        offset = 0
        total = len(data) // 4
        while offset < total:
            if self._file is None:
                self._timed("open", self.index, 0, 0, self._open,
                            captured + round(offset / 48000 * 1e9))
            count = min(total-offset, self.limit-self.samples)
            self._timed("payload", self.index, self.samples, self.samples + count,
                        self._file.writeframesraw, data[offset*4:(offset+count)*4])
            self.samples += count
            offset += count
            if self.samples == self.limit:
                self._timed("rotation", self.index, 0, self.samples, self._finish)
            elif self.samples // 48000 != (self.samples-count) // 48000:
                self._timed("live_header", self.index, self.samples - count, self.samples,
                            self._file.writeframes, b"")

    def _finish(self):
        if self._file is None:
            return
        info = dict(path=self.path.name, samples=self.samples, sample_rate=48000, channels=2,
                    first_capture_monotonic_ns=self.first_capture_ns,
                    end_capture_monotonic_ns=self.first_capture_ns + round(self.samples/48000*1e9))
        if self._finalizer is not None:
            if not self._slots.acquire(blocking=False):
                self._error = RuntimeError('WAV segment finalization queue is full')
                raise self._error
            with self._lock:
                self._pending[self.index] = time.monotonic()
            self._jobs.put_nowait((self.index, self._file, self._stream, info))
        else:
            self._timed("finalize", self.index, 0, info["samples"], self._commit,
                        self._file, self._stream, info)
        self._file = self._stream = None
        self.index += 1

    def _commit(self, file, stream, info):
        try:
            file.close()
            stream.flush()
            os.fsync(stream.fileno())
        finally:
            stream.close()
        self._journal.write(json.dumps(info) + "\n")
        self._journal.flush()
        os.fsync(self._journal.fileno())
        self.events("audio_segment_closed", **info)

    def _finalize(self):
        # Only this worker owns detached files and the journal. Publication of
        # new PCM never waits on a completed segment's header/flush/fsync.
        while not self._closing or not self._jobs.empty():
            try:
                index, file, stream, info = self._jobs.get(timeout=.05)
            except queue.Empty:
                continue
            try:
                started = time.monotonic_ns()
                self._timed("finalize", index, 0, info["samples"], self._commit,
                            file, stream, info)
            except Exception as error:
                if self._error is None:
                    self._error = error
            finally:
                duration = time.monotonic_ns()-started
                if duration > self.max_finalize_duration_ns:
                    self.max_finalize_duration_ns = duration
                    self.slowest_finalize_segment = index
                with self._lock:
                    del self._pending[index]
                self._slots.release()

    def close(self):
        try:
            self._finish()
        finally:
            self._closing = True
            if self._finalizer is not None:
                self._finalizer.join(timeout=5)
                if self._finalizer.is_alive():
                    # Do not close a journal still owned by a live finalizer.
                    raise RuntimeError('WAV segment finalizer did not stop')
            self._journal.close()
        self.check()


def video_segments(directory, *, synthetic):
    directory = Path(directory)
    kind = "media" if synthetic else "video"
    path = directory / f"{kind}.csv"
    if not path.exists():
        return []
    result = []
    with path.open(newline="") as stream:
        for row in csv.reader(stream):
            if len(row) != 3:
                continue  # Last line can be in flight during read-only polling.
            try:
                start, end = float(row[1]), float(row[2])
            except ValueError:
                continue
            result.append(dict(path=Path(row[0]).name, source_start_s=start, source_end_s=end))
    return result


def _part(directory, name):
    if Path(name).name != name or name in ("", ".", ".."):
        raise ValueError("invalid recording part name")
    path = directory / name
    if path.is_symlink():
        raise ValueError("recording parts cannot be symlinks")
    return path


def timestamp_warning_count(line):
    """Observed FFmpeg timestamp correction warnings, including mixed log lines."""
    return line.count("Non-monotonic DTS") + line.count("non monotonically increasing dts")


def video_timing_issues(directory, parts, *, video_part=_part):
    """Retain timing faults separately from successful media payload decoding."""
    directory = Path(directory)
    issues, seen, previous = [], set(), 0.
    if not parts:
        issues.append("no closed video parts")
    for part in parts:
        name = part["path"]
        video_part(directory/"segments", name)
        start, end = part["source_start_s"], part["source_end_s"]
        if name in seen or not (math.isfinite(start) and math.isfinite(end) and 0 <= start < end):
            raise ValueError(f"{name}: duplicate video part or invalid interval")
        if abs(start-previous) > .002:
            issues.append(f"{name}: discontinuous video index ({start-previous:+.9f} s)")
        seen.add(name)
        previous = end
    log = directory/"ffmpeg.log"
    if log.is_file():
        with log.open(errors="replace") as stream:
            warnings = sum(timestamp_warning_count(line) for line in stream)
        if warnings:
            issues.append(f"FFmpeg timestamp correction warnings: {warnings}")
    return issues


def audio_interval(directory, parts, start_ns, samples, output):
    """Copy an exact PCM interval across closed WAV parts, without resampling."""
    remaining = samples
    cursor = start_ns
    with wave.open(str(output), "wb") as target:
        target.setparams((2, 2, 48000, 0, "NONE", "not compressed"))
        for part in parts:
            first = part["first_capture_monotonic_ns"]
            if part["end_capture_monotonic_ns"] <= cursor:
                continue
            if first-cursor > 2_000_000:
                raise ValueError("audio interval contains a timestamp gap")
            begin = max(0, round((cursor-first)*48000/1e9))
            count = min(remaining, part["samples"]-begin)
            if count <= 0:
                continue
            with wave.open(str(_part(Path(directory), part["path"]))) as source:
                if source.getparams()[:3] != (2, 2, 48000):
                    raise ValueError("unsupported PCM format")
                source.setpos(begin)
                while count:
                    size = min(count, 48000)
                    data = source.readframes(size)
                    if len(data) != size*4:
                        raise EOFError("recorded WAV is truncated")
                    target.writeframesraw(data)
                    count -= size
                    remaining -= size
                    begin += size
                cursor = first+round(begin/48000*1e9)
            if not remaining:
                return
        if remaining:
            raise ValueError("closed audio parts do not cover the requested video interval")


def mux_recording(directory, output):
    """Create playable A/V files after recording; raw parts are always retained."""
    from .capture import find_ffmpeg
    import shutil
    import subprocess
    import tempfile
    directory, output = Path(directory).resolve(), Path(output).resolve()
    index = read_json(directory / "recording.json")
    if index.get("quality_status") == "failed":
        raise ValueError("recording quality checks failed; inspect the raw parts and events before muxing")
    session = read_json(directory / 'session.json')
    log_quality = session.get('event_log_quality')
    video_log = session.get('video_quality', {}).get('stderr_log')
    if (session.get('status') != 'completed'
            or (log_quality is not None and (log_quality.get('error') is not None
                                            or log_quality.get('pending_records') != 0))
            or (video_log is not None and (video_log.get('error') is not None
                                           or video_log.get('pending_records') != 0))):
        raise ValueError('session or event log is not completed; retain raw files')
    verify_paired_logs(directory, session)
    issues = video_timing_issues(directory, index["video"])
    if issues:
        raise ValueError("video timing checks failed; retain raw files: "+"; ".join(issues))
    output.mkdir(exist_ok=False)
    native_audio = index["audio_index"] is not None
    parts = directory / "segments"
    audio = ([json.loads(line) for line in (parts / "audio.jsonl").read_text().splitlines()]
             if native_audio else [])
    results = []
    for number, video in enumerate(index["video"]):
        destination = output / f"media-{number:06d}.mp4"
        source = _part(parts, video["path"])
        if native_audio:
            if index["video_host_origin_ns"] is None:
                raise ValueError("video host clock is missing")
            duration = video["source_end_s"]-video["source_start_s"]
            start = index["video_host_origin_ns"]+round(video["source_start_s"]*1e9)
            with tempfile.TemporaryDirectory(prefix=".audio-", dir=output) as temporary:
                pcm = Path(temporary) / "interval.wav"
                audio_interval(parts, audio, start, round(duration*48000), pcm)
                result = subprocess.run([find_ffmpeg(), "-hide_banner", "-v", "error", "-n",
                    "-i", str(source), "-i", str(pcm), "-map", "0:v:0", "-map", "1:a:0",
                    "-c:v", "copy", "-c:a", "aac", "-t", str(duration), "-movflags", "+faststart",
                    str(destination)], capture_output=True, text=True, timeout=120)
                if result.returncode:
                    raise RuntimeError("segment mux failed: " + result.stderr[-2000:])
        else:
            shutil.copyfile(source, destination)
        results.append(dict(path=destination.name, **{k:v for k,v in video.items() if k!="path"}))
    atomic_json(output / "media.json", dict(schema_version=1, source=str(directory), video=results,
        note="Native A/V aligned using device host timestamps; physical synchronization is uncalibrated."))
    return results


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Mux completed continuous segments; preserve all original files.")
    parser.add_argument("directory")
    parser.add_argument("--output", help="new output directory; defaults to recording/muxed")
    args = parser.parse_args()
    output = Path(args.output) if args.output else Path(args.directory) / "muxed"
    results = mux_recording(args.directory, output)
    print(json.dumps(dict(directory=str(output.resolve()), files=len(results))))


if __name__ == "__main__":
    main()

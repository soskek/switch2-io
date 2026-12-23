"""Thread-safe bounded JSONL events using one host monotonic clock."""

from datetime import datetime, timezone
from collections import deque
from contextlib import contextmanager
import hashlib
import io
import json
from pathlib import Path
import os
import queue
import subprocess
import sys
import threading
import time


class EventLog:
    MAX_PENDING = 2048
    MAX_PENDING_BYTES = 8*1024**2
    MAX_RECORD_BYTES = 1024**2
    MAX_BATCH_BYTES = 65536
    MAX_BATCH_RECORDS = 128
    FLUSH_SECONDS = .25

    def __init__(self, path, *, async_write=False, raw_text=False):
        self.path = Path(path)
        self._raw_text = raw_text
        self._file = self.path.open("x", encoding="utf-8",
                                   buffering=65536 if raw_text or async_write else 1)
        self._lock = threading.Lock()
        self._error = None
        self._closing = False
        self._pending = deque()
        self._pending_bytes = 0
        self._accepted = self._written = self._batches = 0
        self._max_pending_bytes = self._max_batch_bytes = self._max_batch_records = 0
        self._max_wait_ns = 0
        self._active = None
        self._recent = deque(maxlen=16)
        self._phases = {name: dict(count=0, total_ns=0, maximum=None)
                        for name in ('write', 'flush', 'close')}
        self._jobs = queue.Queue(maxsize=self.MAX_PENDING)
        self._worker = None
        self.max_write_duration_ns = 0
        if async_write:
            self._worker = threading.Thread(target=self._write, daemon=True)
            self._worker.start()
        self.origin_ns = time.monotonic_ns()
        if not raw_text:
            self("clock", unix_ns=time.time_ns(), monotonic_ns=self.origin_ns,
                 utc=datetime.now(timezone.utc).isoformat())

    def __call__(self, event, **fields):
        record = {"event": event, "host_monotonic_ns": time.monotonic_ns(), **fields}
        encoded = json.dumps(record, ensure_ascii=False) + "\n"
        if self._raw_text:
            raise TypeError('raw text log accepts write(), not JSON events')
        self.write(encoded)

    def write(self, encoded):
        if not isinstance(encoded, str):
            raise TypeError('text log requires a string')
        size = len(encoded.encode('utf-8'))
        with self._lock:
            if self._closing:
                raise ValueError('event log is closed')
            self._check_locked()
            if (size > self.MAX_RECORD_BYTES
                    or self._worker is not None and (len(self._pending) >= self.MAX_PENDING
                    or self._pending_bytes+size > self.MAX_PENDING_BYTES)):
                self._error = RuntimeError('event log queue is full or byte limit exceeded')
                raise self._error
            if self._worker is None:
                self._write_all(encoded)
            else:
                self._pending.append((time.monotonic(), size))
                self._pending_bytes += size
                self._max_pending_bytes = max(self._max_pending_bytes, self._pending_bytes)
                self._accepted += 1
                self._jobs.put_nowait((encoded, size))
        return len(encoded)

    def _write_all(self, encoded):
        offset = 0
        while offset < len(encoded):
            written = self._file.write(encoded[offset:])
            if type(written) is not int or not 0 < written <= len(encoded)-offset:
                raise OSError('event log write made invalid or zero progress')
            offset += written

    def _check_locked(self):
        if self._error is not None:
            raise RuntimeError('event log write failed: '+str(self._error)) from self._error
        if self._pending and time.monotonic()-self._pending[0][0] > 5:
            self._error = RuntimeError('event log write stalled for over five seconds')
            raise self._error

    def check(self):
        with self._lock:
            self._check_locked()

    def wait_until_flushed(self):
        """Wait for the current JSON prefix, retaining the existing five-second age limit.

        This is a startup readiness check, not fsync or a promise that later I/O
        will be healthy. Producers/worker remain independent of this wait.
        """
        if self._raw_text:
            raise ValueError('startup flush requires a JSON event log')
        began = time.monotonic_ns()
        with self._lock:
            if self._closing:
                raise ValueError('event log is closed')
            self._check_locked()
            target = self._accepted
        while True:
            with self._lock:
                self._check_locked()
                if self._worker is None or self._written >= target:
                    return dict(target_records=target, written_records=self._written,
                                start_ns=began, end_ns=time.monotonic_ns(),
                                fsync_performed=False)
                if not self._worker.is_alive():
                    self._error = RuntimeError('event log worker stopped before startup flush')
                    self._check_locked()
            time.sleep(.01)

    @contextmanager
    def _phase(self, name, records=0, size=0):
        span = dict(phase=name, start_ns=time.monotonic_ns(), records=records, bytes=size)
        with self._lock:
            self._active = span
        try:
            yield
        except Exception as error:
            span['error'] = type(error).__name__
            raise
        finally:
            span = dict(span, end_ns=time.monotonic_ns())
            span['duration_ns'] = span['end_ns']-span['start_ns']
            with self._lock:
                stats = self._phases[name]
                stats['count'] += 1
                stats['total_ns'] += span['duration_ns']
                if stats['maximum'] is None or span['duration_ns'] > stats['maximum']['duration_ns']:
                    stats['maximum'] = dict(span)
                if span['duration_ns'] >= 100_000_000 or 'error' in span:
                    self._recent.append(dict(span))
                if name == 'close' and span['duration_ns'] > 5_000_000_000 and self._error is None:
                    self._error = RuntimeError('event log close stalled for over five seconds')
                self._active = None

    def diagnostics(self):
        with self._lock:
            active = None if self._active is None else dict(self._active)
            if active is not None:
                active['elapsed_ns'] = max(0, time.monotonic_ns()-active['start_ns'])
            return dict(background=self._worker is not None, raw_text=self._raw_text,
                        pending_records=len(self._pending), pending_bytes=self._pending_bytes,
                        accepted_records=self._accepted, written_records=self._written,
                        batches=self._batches, max_batch_records=self._max_batch_records,
                        max_batch_bytes=self._max_batch_bytes, max_pending_bytes=self._max_pending_bytes,
                        oldest_age_s=0 if not self._pending else max(0,time.monotonic()-self._pending[0][0]),
                        max_wait_ns=self._max_wait_ns,
                        worker_alive=self._worker is not None and self._worker.is_alive(),
                        max_write_duration_ns=self.max_write_duration_ns,
                        active=active, recent_slow_or_failed=[dict(s) for s in self._recent],
                        phases={name: dict(count=s['count'],total_ns=s['total_ns'],
                            maximum=None if s['maximum'] is None else dict(s['maximum']))
                            for name,s in self._phases.items()},
                        error=None if self._error is None else str(self._error))

    def _commit_batch(self, batch):
        encoded = ''.join(text for text, _ in batch)
        size = sum(n for _, n in batch)
        count = len(batch)
        started = time.monotonic_ns()
        try:
            with self._phase('write', count, size):
                self._write_all(encoded)
            if not self._raw_text:
                with self._phase('flush', count, size):
                    self._file.flush()
        finally:
            with self._lock:
                self.max_write_duration_ns = max(self.max_write_duration_ns, time.monotonic_ns()-started)
        with self._lock:
            wait = max(0, round((time.monotonic()-self._pending[0][0])*1e9))
            self._max_wait_ns = max(self._max_wait_ns, wait)
            if wait > 5_000_000_000 and self._error is None:
                self._error = RuntimeError('event log write stalled for over five seconds')
            for _ in batch:
                _, n = self._pending.popleft()
                self._pending_bytes -= n
            self._written += count
            self._batches += 1
            self._max_batch_bytes = max(self._max_batch_bytes, size)
            self._max_batch_records = max(self._max_batch_records, count)

    def _write(self):
        batch = []
        size = 0
        deadline = None
        try:
            while not self._closing or not self._jobs.empty() or batch:
                if batch and (self._closing and self._jobs.empty() or time.monotonic() >= deadline):
                    self._commit_batch(batch)
                    batch, size, deadline = [], 0, None
                    continue
                try:
                    job = self._jobs.get(timeout=.05 if deadline is None else
                                         max(0,min(.05,deadline-time.monotonic())))
                except queue.Empty:
                    continue
                if batch and size+job[1] > self.MAX_BATCH_BYTES:
                    self._commit_batch(batch)
                    batch, size, deadline = [], 0, None
                if not batch:
                    deadline = time.monotonic()+self.FLUSH_SECONDS
                batch.append(job)
                size += job[1]
                if self._raw_text or size >= self.MAX_BATCH_BYTES or len(batch) >= self.MAX_BATCH_RECORDS:
                    self._commit_batch(batch)
                    batch, size, deadline = [], 0, None
        except Exception as error:
            with self._lock:
                if self._error is None:
                    self._error = error
        finally:
            try:
                with self._phase('close'):
                    self._file.close()
            except Exception as error:
                with self._lock:
                    if self._error is None:
                        self._error = error

    def close(self):
        with self._lock:
            self._closing = True
        if self._worker is None:
            self._file.close()
        else:
            self._worker.join(timeout=5)
            if self._worker.is_alive():
                with self._lock:
                    if self._error is None:
                        self._error = RuntimeError('event log writer did not stop')
        self.check()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class PairedEventLog(EventLog):
    """One bounded live journal. Restore the two original logs after capture closes."""
    JOURNAL = 'capture-logs.s2log'
    FILES = {b'J': 'events.jsonl', b'R': 'ffmpeg.log'}
    MAX_JOURNAL_BYTES = 64 * 1024**2
    SMALL_RESTORE_BYTES = 8 * 1024**2

    def __init__(self, directory):
        self._lane_lock = threading.Lock()
        self._digests = {tag: hashlib.sha256() for tag in self.FILES}
        self._counts = {tag: 0 for tag in self.FILES}
        self._journal_size = 0
        self._journal_digest = hashlib.sha256()
        self._raw_closed = self._raw_drained = False
        self._restored = None
        self._restore_attempted = False
        self._directory = Path(directory)
        super().__init__(self._directory/self.JOURNAL, async_write=True)

    def write(self, encoded):
        return self._append(b'J', encoded)

    def _append(self, tag, text):
        payload = text.encode('utf-8')
        length = len(payload)
        with self._lane_lock:
            if tag == b'R' and self._raw_closed:
                raise ValueError('raw log lane is closed')
            if not 0 < length <= self.MAX_RECORD_BYTES-9 or self._journal_size+length+9 > self.MAX_JOURNAL_BYTES:
                with self._lock:
                    self._error = self._error or ValueError('paired journal size limit exceeded')
                    raise self._error
            header = f'{tag.decode()}{length:08x}'
            super().write(header+text)
            self._journal_digest.update(header.encode('ascii'))
            self._journal_digest.update(payload)
            self._digests[tag].update(payload)
            self._counts[tag] += 1
            self._journal_size += length+9
        return len(text)

    def diagnostics(self):
        stats = super().diagnostics()
        with self._lane_lock:
            stats.update(layout='paired-journal-v1', counters_scope='both channels',
                         journal_bytes=self._journal_size,
                         journal_sha256=self._journal_digest.hexdigest(),
                         records_by_file={self.FILES[k]:n for k,n in self._counts.items()},
                         restored=self._restored)
        return stats

    def close_raw(self):
        with self._lane_lock:
            self._raw_closed = True
        self.wait_until_flushed()
        self._raw_drained = True

    @staticmethod
    def records(source):
        total = 0
        while header := source.read(9):
            if (len(header) != 9 or header[:1] not in PairedEventLog.FILES
                    or any(c not in b'0123456789abcdef' for c in header[1:])):
                raise ValueError('invalid paired log header')
            length = int(header[1:], 16)
            total += length+9
            if not 0 < length <= EventLog.MAX_RECORD_BYTES-9 or total > PairedEventLog.MAX_JOURNAL_BYTES:
                raise ValueError('invalid paired log length')
            payload = source.read(length)
            if len(payload) != length:
                raise EOFError('truncated paired log record')
            yield header[:1], payload

    @classmethod
    def _restore_small(cls, directory, journal, expected, journal_sha):
        data = journal.read(cls.SMALL_RESTORE_BYTES + 1)
        if len(data) > cls.SMALL_RESTORE_BYTES or hashlib.sha256(data).hexdigest() != journal_sha:
            raise ValueError('paired journal bytes differ from submitted records')
        lanes = {tag: bytearray() for tag in cls.FILES}
        counts = dict.fromkeys(cls.FILES, 0)
        for tag, payload in cls.records(io.BytesIO(data)):
            lanes[tag].extend(payload)
            counts[tag] += 1
        for tag, content in lanes.items():
            digest = hashlib.sha256(content).hexdigest()
            if dict(records=counts[tag], sha256=digest) != expected[tag.decode()]:
                raise ValueError('paired log count or SHA differs before restoration')
        for tag, name in cls.FILES.items():
            path = directory/name
            content = lanes.pop(tag)
            with path.open('xb', buffering=0) as target:
                if target.write(content) != len(content):
                    raise OSError('short paired log restoration write')
            with path.open('rb') as restored:
                if hashlib.file_digest(restored, 'sha256').hexdigest() != expected[tag.decode()]['sha256']:
                    raise ValueError('restored log SHA differs from submitted content')

    @classmethod
    def restore(cls, directory, expected, journal_sha):
        """Reopen only the fixed journal and create original outputs exclusively."""
        directory = Path(directory)
        if set(expected) != {tag.decode() for tag in cls.FILES}:
            raise ValueError('invalid paired log channels')
        fd = os.open(directory/cls.JOURNAL, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, 'rb') as journal:
            size = os.fstat(fd).st_size
            if size > cls.MAX_JOURNAL_BYTES:
                raise ValueError('paired journal size limit exceeded')
            if size <= cls.SMALL_RESTORE_BYTES:
                return cls._restore_small(directory, journal, expected, journal_sha)
            if hashlib.file_digest(journal, 'sha256').hexdigest() != journal_sha:
                raise ValueError('paired journal bytes differ from submitted records')
        for tag, name in cls.FILES.items():
            path = directory/name
            count = 0
            fd = os.open(directory/cls.JOURNAL, os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(fd,'rb') as source, path.open('xb') as target:
                for kind, payload in cls.records(source):
                    if kind == tag:
                        if target.write(payload) != len(payload):
                            raise OSError('short paired log restoration write')
                        count += 1
            with path.open('rb') as restored:
                digest = hashlib.file_digest(restored, 'sha256').hexdigest()
            if dict(records=count, sha256=digest) != expected[tag.decode()]:
                raise ValueError('restored log count or SHA differs from submitted content')

    def _restore(self):
        with self._lane_lock:
            expected = {tag.decode():dict(records=self._counts[tag],
                                          sha256=self._digests[tag].hexdigest())
                        for tag in self.FILES}
        # A blocked restore must not strand a writer in this process. run() kills
        # and reaps the helper on timeout; any partial outputs belong to a failed run.
        subprocess.run([sys.executable, '-m', 'mac.event_log', str(self._directory),
                        json.dumps(expected), self._journal_digest.hexdigest()], check=True,
                       timeout=5, stdout=subprocess.DEVNULL)
        self._restored = {self.FILES[tag]:expected[tag.decode()] for tag in self.FILES}

    def close(self):
        try:
            super().close()
        finally:
            if not self._worker.is_alive() and not self._restore_attempted:
                self._restore_attempted = True
                try:
                    self._restore()
                except Exception as error:
                    with self._lock:
                        self._error = self._error or error
        self.check()


class PairedRawLog:
    def __init__(self, owner):
        self.owner = owner

    def write(self, text):
        return self.owner._append(b'R', text)

    def check(self):
        self.owner.check()

    def close(self):
        self.owner.close_raw()

    def diagnostics(self):
        stats = self.owner.diagnostics()
        stats['shared_pending_records'] = stats['pending_records']
        if self.owner._raw_drained:
            stats['pending_records'] = 0
        stats['raw_channel_drained'] = self.owner._raw_drained
        return stats


def verify_paired_logs(directory, session):
    if not (session.get('capture') or {}).get('paired_logs'):
        return
    quality = session.get('event_log_quality') or {}
    files = quality.get('restored') or {}
    if set(files) != set(PairedEventLog.FILES.values()):
        raise ValueError('paired logs were not fully restored')
    if any(not isinstance(v, dict) or not isinstance(v.get('sha256'), str) for v in files.values()):
        raise ValueError('invalid paired log restoration receipt')
    hashes = {name:v['sha256'] for name,v in files.items()}
    hashes[PairedEventLog.JOURNAL] = quality.get('journal_sha256')
    for name, expected in hashes.items():
        path = Path(directory)/name
        if not path.is_file() or path.is_symlink() or path.stat().st_size > PairedEventLog.MAX_JOURNAL_BYTES:
            raise ValueError(f'invalid paired log file: {name}')
        with path.open('rb') as stream:
            if hashlib.file_digest(stream, 'sha256').hexdigest() != expected:
                raise ValueError(f'paired log SHA mismatch: {name}')


if __name__ == '__main__':
    PairedEventLog.restore(Path(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3])

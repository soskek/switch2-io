"""Capture logging must not hold observations behind disk I/O or hide failures."""
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from mac.capture import CaptureConfig
from mac.event_log import EventLog
from mac.session import Session


class EventLogTests(unittest.TestCase):
    def wrapped_open(self, entered, release, *, fail=False):
        original = Path.open
        def opened(path, *args, **kwargs):
            stream = original(path, *args, **kwargs)
            class Writer:
                def write(self, text):
                    entered.set()
                    release.wait(2)
                    if fail:
                        raise OSError('injected log disk failure')
                    return stream.write(text)
                def flush(self):
                    stream.flush()
                def close(self):
                    stream.close()
            return Writer()
        return opened

    def test_raw_text_log_preserves_exact_lines_without_inserting_json_clock(self):
        entered, release = threading.Event(), threading.Event()
        lines = ['[Parsed_showinfo_2] n:0 pts:0 pts_time:0\n',
                 '[Parsed_showinfo_2] color_range:pc\n']
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'ffmpeg.log'
            with patch.object(Path, 'open', self.wrapped_open(entered, release)):
                log = EventLog(path, async_write=True, raw_text=True)
            try:
                log.write(lines[0])
                self.assertTrue(entered.wait(1))
                log.write(lines[1])
                self.assertEqual(log.diagnostics()['pending_records'], 2)
                with self.assertRaises(TypeError):
                    log('forbidden_json_event')
            finally:
                release.set()
                log.close()
            self.assertEqual(path.read_text(), ''.join(lines))
            self.assertEqual(log.diagnostics()['pending_records'], 0)

    def test_delayed_disk_writer_preserves_order_without_blocking_producers(self):
        entered, release = threading.Event(), threading.Event()
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'events.jsonl'
            with patch.object(Path, 'open', self.wrapped_open(entered, release)):
                log = EventLog(path, async_write=True)
            try:
                self.assertTrue(entered.wait(1))
                log('first', value=1)
                log('second', value=2)
                self.assertEqual(log.diagnostics()['pending_records'], 3)
                log.check()
            finally:
                release.set()
                log.close()
            rows = list(map(json.loads, path.read_text().splitlines()))
            self.assertEqual([r['event'] for r in rows], ['clock', 'first', 'second'])
            self.assertEqual(log.diagnostics()['pending_records'], 0)
            self.assertFalse(log._worker.is_alive())

    def test_queue_overflow_remains_failed_even_after_drain(self):
        entered, release = threading.Event(), threading.Event()
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'events.jsonl'
            with patch.object(Path, 'open', self.wrapped_open(entered, release)), patch.object(EventLog, 'MAX_PENDING', 2):
                log = EventLog(path, async_write=True)
                try:
                    self.assertTrue(entered.wait(1))
                    log('accepted')
                    with self.assertRaisesRegex(RuntimeError, 'queue is full'):
                        log('refused')
                finally:
                    release.set()
                    with self.assertRaisesRegex(RuntimeError, 'queue is full'):
                        log.close()
            self.assertEqual([r['event'] for r in map(json.loads, path.read_text().splitlines())],
                             ['clock', 'accepted'])
            self.assertFalse(log._worker.is_alive())

    def test_disk_failure_propagates_to_health_and_close_without_deleting_log(self):
        entered, release = threading.Event(), threading.Event()
        release.set()
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'events.jsonl'
            with patch.object(Path, 'open', self.wrapped_open(entered, release, fail=True)):
                log = EventLog(path, async_write=True)
            log._worker.join(1)
            with self.assertRaisesRegex(RuntimeError, 'injected log disk failure'):
                log.check()
            with self.assertRaisesRegex(RuntimeError, 'injected log disk failure'):
                log.close()
            self.assertTrue(path.exists())
            self.assertFalse(log._worker.is_alive())

    def test_five_second_log_backlog_stays_failed_after_drain(self):
        entered, release = threading.Event(), threading.Event()
        with tempfile.TemporaryDirectory() as root:
            with patch.object(Path, 'open', self.wrapped_open(entered, release)):
                log = EventLog(Path(root)/'events.jsonl', async_write=True)
            try:
                self.assertTrue(entered.wait(1))
                with patch('mac.event_log.time.monotonic', return_value=time.monotonic()+6):
                    with self.assertRaisesRegex(RuntimeError, 'over five seconds'):
                        log.check()
            finally:
                release.set()
                with self.assertRaisesRegex(RuntimeError, 'over five seconds'):
                    log.close()
            self.assertFalse(log._worker.is_alive())

    def test_session_cannot_be_completed_when_final_log_close_fails(self):
        class FailingClose(EventLog):
            def close(self):
                super().close()
                raise OSError('injected final log close failure')
        class Capture:
            frames_received = audio_blocks_received = 0
            audio_quality = None
            video_quality = {}
            def __init__(self, *args): pass
            def start(self): pass
            def close(self): pass
        with tempfile.TemporaryDirectory() as root, patch('mac.session.EventLog', FailingClose), \
             patch('mac.session.Capture', Capture):
            session = Session(root=root, config=CaptureConfig(synthetic=True))
            with self.assertRaisesRegex(RuntimeError, 'injected final log close failure'):
                with session:
                    pass
            saved = json.loads((session.directory/'session.json').read_text())
            self.assertEqual(saved['status'], 'failed')
            self.assertIn('injected final log close failure', saved['cleanup_errors'])
            self.assertFalse(session.events._worker.is_alive())

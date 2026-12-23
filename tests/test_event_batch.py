"""Batched disk writes retain every accepted record or fail explicitly."""
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from mac.event_log import EventLog


class EventBatchTests(unittest.TestCase):
    def open_writer(self, *, entered=None, release=None, partial=False, fail=None):
        original = Path.open
        writers = []
        def opened(path, *args, **kwargs):
            stream = original(path, *args, **kwargs)
            class Writer:
                writes = 0
                flushes = 0
                def write(self, text):
                    self.writes += 1
                    if fail == 'zero': return 0
                    if fail == 'write': raise OSError('injected batch write failure')
                    return stream.write(text[:max(1,len(text)//3)] if partial else text)
                def flush(self):
                    self.flushes += 1
                    if entered is not None:
                        entered.set()
                        if not release.wait(2): raise TimeoutError('test flush gate timeout')
                    if fail == 'flush': raise OSError('injected batch flush failure')
                    stream.flush()
                def close(self):
                    stream.close()
                    if fail == 'close': raise OSError('injected batch close failure')
            writer = Writer(); writers.append(writer)
            return writer
        return opened, writers

    def test_close_batches_all_accepted_unicode_records_in_order(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'events.jsonl'
            opened, writers = self.open_writer()
            with patch.object(Path,'open',opened): log = EventLog(path,async_write=True)
            for i in range(500): log('number', i=i, text='原画')
            log.close()
            rows = list(map(json.loads,path.read_text().splitlines()))
            self.assertEqual([r['i'] for r in rows[1:]],list(range(500)))
            self.assertTrue(all(r['text']=='原画' for r in rows[1:]))
            self.assertLess(writers[0].writes,20)
            d=log.diagnostics()
            self.assertEqual(d['written_records'],d['accepted_records'])
            self.assertEqual(d['pending_records'],0)
            self.assertEqual(d['pending_bytes'],0)
            self.assertLessEqual(d['max_batch_records'],128)
            self.assertLessEqual(d['max_batch_bytes'],65536)
            self.assertFalse(d['worker_alive'])

    def test_blocked_flush_is_pending_and_diagnostics_do_not_take_io_lock(self):
        entered,release=threading.Event(),threading.Event()
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'events.jsonl';opened,_=self.open_writer(entered=entered,release=release)
            with patch.object(Path,'open',opened): log=EventLog(path,async_write=True)
            try:
                self.assertTrue(entered.wait(1))
                d=log.diagnostics();self.assertEqual(d['active']['phase'],'flush')
                self.assertEqual(d['pending_records'],1)
                log('while_flush_blocked')
                self.assertEqual(log.diagnostics()['pending_records'],2)
                d['active']['phase']='changed'
                self.assertEqual(log.diagnostics()['active']['phase'],'flush')
            finally:
                release.set();log.close()
            self.assertEqual(len(path.read_text().splitlines()),2)
            self.assertEqual(log.diagnostics()['pending_records'],0)

    def test_partial_character_writes_preserve_multibyte_utf8_exactly(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'events.jsonl';opened,_=self.open_writer(partial=True)
            with patch.object(Path,'open',opened): log=EventLog(path,async_write=True)
            for i in range(40):log('partial',i=i,text='音符🎵原画'*20)
            log.close()
            rows=list(map(json.loads,path.read_text().splitlines()))
            self.assertEqual([r['i']for r in rows[1:]],list(range(40)))
            self.assertTrue(all(r['text']=='音符🎵原画'*20 for r in rows[1:]))

    def test_write_flush_zero_progress_and_close_errors_are_sticky(self):
        for fail in ('write','flush','zero','close'):
            with self.subTest(fail=fail),tempfile.TemporaryDirectory()as root:
                path=Path(root)/'events.jsonl';opened,_=self.open_writer(fail=fail)
                with patch.object(Path,'open',opened):log=EventLog(path,async_write=True)
                log('accepted')
                with self.assertRaises(RuntimeError):log.close()
                self.assertIsNotNone(log.diagnostics()['error'])
                self.assertFalse(log.diagnostics()['worker_alive'])
                with self.assertRaises(RuntimeError):log.check()
                if fail!='close':self.assertEqual(log.diagnostics()['written_records'],0)
                self.assertTrue(path.exists())

    def test_byte_capacity_includes_active_and_rejects_oversize_records(self):
        entered,release=threading.Event(),threading.Event()
        with tempfile.TemporaryDirectory()as root:
            path=Path(root)/'events.jsonl';opened,_=self.open_writer(entered=entered,release=release)
            with patch.object(Path,'open',opened):log=EventLog(path,async_write=True)
            try:
                self.assertTrue(entered.wait(1))
                pending=log.diagnostics()['pending_bytes']
                with patch.object(log,'MAX_PENDING_BYTES',pending+10):
                    with self.assertRaisesRegex(RuntimeError,'byte limit'):log.write('x'*11)
            finally:
                release.set()
                with self.assertRaises(RuntimeError):log.close()
            self.assertEqual(log.diagnostics()['accepted_records'],1)
            sync=EventLog(Path(root)/'large.jsonl')
            with self.assertRaises(RuntimeError):sync.write('x'*(sync.MAX_RECORD_BYTES+1))
            with self.assertRaises(RuntimeError):sync.close()

    def test_oldest_age_over_five_seconds_fails_even_if_batch_later_flushes(self):
        entered,release=threading.Event(),threading.Event()
        with tempfile.TemporaryDirectory()as root:
            opened,_=self.open_writer(entered=entered,release=release)
            with patch.object(Path,'open',opened):log=EventLog(Path(root)/'events.jsonl',async_write=True)
            try:
                self.assertTrue(entered.wait(1))
                with patch('mac.event_log.time.monotonic',return_value=time.monotonic()+6):
                    with self.assertRaisesRegex(RuntimeError,'five seconds'):log.check()
            finally:
                release.set()
                with self.assertRaises(RuntimeError):log.close()
            self.assertEqual(log.diagnostics()['written_records'],1)
            self.assertEqual(log.diagnostics()['pending_records'],0)

    def test_phase_history_is_bounded_and_snapshot_does_not_mutate_maximum(self):
        with tempfile.TemporaryDirectory()as root:
            log=EventLog(Path(root)/'events.jsonl')
            for i in range(20):
                try:
                    with log._phase('write',1,1):raise OSError('phase failure')
                except OSError:pass
            d=log.diagnostics();self.assertEqual(len(d['recent_slow_or_failed']),16)
            d['phases']['write']['maximum']['bytes']=999
            self.assertEqual(log.diagnostics()['phases']['write']['maximum']['bytes'],1)
            log.close()

    def test_close_timeout_stays_failed_after_blocked_flush_eventually_drains(self):
        entered,release=threading.Event(),threading.Event()
        original=Path.open
        def opened(path,*args,**kwargs):
            stream=original(path,*args,**kwargs)
            class Writer:
                def write(self,text):return stream.write(text)
                def flush(self):
                    entered.set()
                    if not release.wait(10):raise TimeoutError('test release missing')
                    stream.flush()
                def close(self):stream.close()
            return Writer()
        with tempfile.TemporaryDirectory()as root:
            with patch.object(Path,'open',opened):log=EventLog(Path(root)/'events.jsonl',async_write=True)
            try:
                self.assertTrue(entered.wait(1))
                with self.assertRaisesRegex(RuntimeError,'did not stop'):log.close()
                self.assertTrue(log.diagnostics()['worker_alive'])
                self.assertEqual(log.diagnostics()['pending_records'],1)
            finally:
                release.set();log._worker.join(2)
            self.assertFalse(log.diagnostics()['worker_alive'])
            self.assertEqual(log.diagnostics()['pending_records'],0)
            with self.assertRaisesRegex(RuntimeError,'did not stop'):log.check()

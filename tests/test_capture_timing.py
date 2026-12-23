"""Controlled phase stalls, not a physical capture/USB performance test."""
import io
import queue
import threading
import unittest
from types import SimpleNamespace

from mac.capture import Capture, CaptureConfig, _PhaseTiming


class CaptureTimingTests(unittest.TestCase):
    def capture(self, events=None):
        return Capture('unused', CaptureConfig(synthetic=True, audio_device=None,
                        observation_width=1, observation_height=1), events=events)

    def test_blocked_raw_read_and_metadata_wait_remain_distinguishable_in_status(self):
        read_entered, read_release = threading.Event(), threading.Event()
        meta_entered, meta_release = threading.Event(), threading.Event()
        class Pipe(io.BytesIO):
            def read(self, size):
                if self.tell() == 0:
                    read_entered.set()
                    if not read_release.wait(2):
                        raise TimeoutError('test raw release missing')
                return super().read(size)
        class Metadata(queue.Queue):
            def get(self, timeout=None):
                meta_entered.set()
                if not meta_release.wait(2):
                    raise TimeoutError('test metadata release missing')
                return super().get(timeout=timeout)
        now = [0]
        capture = self.capture()
        capture._video_timing = _PhaseTiming(capture._video_timing.snapshot()['phases'], clock=lambda: now[0])
        capture._process = SimpleNamespace(stdout=Pipe(b'abc'))
        capture._video_meta = Metadata()
        capture._video_meta.put((0, 0.))
        worker = threading.Thread(target=capture._guard, args=(capture._read_video, ()))
        worker.start()
        try:
            self.assertTrue(read_entered.wait(1))
            now[0] = 150_000_000
            active = capture.quality_snapshot()['video']['timing_diagnostics']['active']
            self.assertEqual((active['phase'], active['elapsed_ns']), ('rgb_read', 150_000_000))
            now[0] = 200_000_000
            read_release.set()
            self.assertTrue(meta_entered.wait(1))
            now[0] = 310_000_000
            active = capture.quality_snapshot()['video']['timing_diagnostics']['active']
            self.assertEqual((active['phase'], active['elapsed_ns']), ('metadata_wait', 110_000_000))
        finally:
            read_release.set(); meta_release.set(); worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertIsNone(capture._error)
        self.assertEqual(capture._frame.rgb, b'abc')
        summary = capture.quality_snapshot()['video']['timing_diagnostics']
        self.assertEqual(summary['phases']['rgb_read']['maximum']['duration_ns'], 200_000_000)
        self.assertEqual(summary['phases']['metadata_wait']['maximum']['duration_ns'], 110_000_000)
        self.assertEqual(summary['phases']['frame_publish']['count'], 1)
        self.assertFalse(capture.quality_snapshot()['source_frames_complete_verified'])

    def test_event_submission_and_condition_publication_are_separate_spans(self):
        entered, release = threading.Event(), threading.Event()
        def events(name, **fields):
            if name == 'frame':
                entered.set()
                if not release.wait(2):
                    raise TimeoutError('test event release missing')
        capture = self.capture(events)
        capture._process = SimpleNamespace(stdout=io.BytesIO(b'abc'))
        capture._video_meta.put((0, 0.))
        worker = threading.Thread(target=capture._guard, args=(capture._read_video, ()))
        # Holding publication's condition does not prevent live timing snapshots.
        with capture._condition:
            worker.start()
            try:
                self.assertTrue(entered.wait(1))
                self.assertEqual(capture.quality_snapshot()['video']['timing_diagnostics']['active']['phase'], 'frame_event_submit')
                self.assertIsNone(capture._frame)
                release.set()
                # Publication remains blocked by this thread's condition lock;
                # timing snapshots must remain readable independently of it.
                import time
                until = time.monotonic()+1
                while time.monotonic()<until:
                    active=capture.quality_snapshot()['video']['timing_diagnostics']['active']
                    if active and active['phase']=='frame_publish':
                        break
                    threading.Event().wait(.001)
                self.assertEqual(active['phase'], 'frame_publish')
                self.assertIsNone(capture._frame)
            finally:
                release.set()
        worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(capture.frames_received, 1)
        self.assertEqual(capture._frame.index, 0)

    def test_truncated_rgb_and_mismatched_metadata_stay_failed_in_their_phase(self):
        for data, meta, expected_phase in ((b'ab', None, 'rgb_read'),
                                           (b'abc', (9, 0.), 'frame_prepare')):
            capture = self.capture()
            capture._process = SimpleNamespace(stdout=io.BytesIO(data))
            if meta is not None:
                capture._video_meta.put(meta)
            capture._guard(capture._read_video, ())
            self.assertIsNotNone(capture._error)
            self.assertEqual(capture.frames_received, 0)
            diagnostic = capture.quality_snapshot()['video']['timing_diagnostics']
            self.assertEqual(diagnostic['recent_slow_or_failed'][-1]['phase'], expected_phase)
            self.assertIn('error', diagnostic['recent_slow_or_failed'][-1])
            self.assertIsNone(diagnostic['active'])

    def test_timing_storage_is_bounded_and_snapshots_own_nested_metadata(self):
        now = [0]
        timing = _PhaseTiming(('read',), clock=lambda: now[0])
        for frame_id in range(40):
            with timing.phase('read', frame_id):
                now[0] += 100_000_000 + frame_id
        snapshot = timing.snapshot()
        self.assertEqual(len(snapshot['recent_slow_or_failed']), 16)
        self.assertEqual(snapshot['phases']['read']['count'], 40)
        self.assertEqual(snapshot['phases']['read']['maximum']['frame_id'], 39)
        snapshot['phases']['read']['maximum']['frame_id'] = -1
        snapshot['recent_slow_or_failed'][0]['frame_id'] = -1
        self.assertEqual(timing.snapshot()['phases']['read']['maximum']['frame_id'], 39)
        self.assertEqual(timing.snapshot()['recent_slow_or_failed'][0]['frame_id'], 24)
        with self.assertRaises(ValueError):
            with timing.phase('unbounded-new-name', 0):
                pass

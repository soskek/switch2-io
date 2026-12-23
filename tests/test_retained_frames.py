"""Exact, bounded observation history is independent of input authorization."""
import os
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from mac.bridge import BridgeState
from mac.bridge_client import BridgeClient
from mac.capture import Capture, CaptureConfig, Frame


class RetainedFrameTests(unittest.TestCase):
    def test_real_pipe_publishes_exact_original_frames_and_evicts(self):
        cfg = CaptureConfig(observation_width=1, observation_height=1, retain_recent_frames=True)
        cap = Capture('unused', cfg)
        read_fd, write_fd = os.pipe()
        with os.fdopen(read_fd, 'rb', buffering=0) as source:
            cap._process = SimpleNamespace(stdout=source)
            cap._video_start_s = time.monotonic() - .08
            times = [index / 1000 + (.03 if index >= 10 else 0) for index in range(20)]
            reader = threading.Thread(target=cap._guard, args=(cap._read_video, ()))
            reader.start()
            try:
                for index, pts in enumerate(times):
                    cap._video_meta.put((index, pts))
                    os.write(write_fd, bytes([index]) * 3)
                with cap._condition:
                    self.assertTrue(cap._condition.wait_for(lambda: cap.frames_received == 20, timeout=2))
                for index in range(4, 20):
                    frame = cap.retained_frame(index)
                    self.assertEqual(frame.rgb, bytes([index]) * 3)
                    self.assertEqual(frame.capture_monotonic_ns, round((cap._video_start_s + times[index]) * 1e9))
                    self.assertEqual(frame.source_pts_gaps, int(index >= 10))
                self.assertIs(cap.retained_frame(19), cap._frame)
                for missing in (3, 20):
                    with self.assertRaisesRegex(RuntimeError, 'unavailable'):
                        cap.retained_frame(missing)
            finally:
                os.close(write_fd)
                reader.join(2)
            self.assertFalse(reader.is_alive())
            with self.assertRaises(RuntimeError):
                cap.retained_frame(19)

    def test_limits_clock_and_quality(self):
        with self.assertRaisesRegex(RuntimeError, 'disabled'):
            Capture('unused').retained_frame(0)
        for kwargs in (dict(retain_recent_frames=1), dict(retain_recent_frames=True, observation_width=10**7)):
            with self.assertRaises(ValueError):
                CaptureConfig(**kwargs)
        cap = Capture('unused', CaptureConfig(retain_recent_frames=True, observation_width=1024, observation_height=1024))
        self.assertEqual(cap._recent_frames.maxlen, 4)
        frame = Frame(7, 0, 10**9, 1, 1, b'abc', 10**9)
        cap._recent_frames.append(frame)
        for now in (10**9-1, 1_250_000_001):
            with patch('mac.capture.time.monotonic_ns', return_value=now), self.assertRaisesRegex(RuntimeError, 'clock'):
                cap.retained_frame(7)
        with patch('mac.capture.time.monotonic_ns', return_value=1_250_000_000):
            self.assertIs(cap.retained_frame(7), frame)
        for index in (True, -1, 7.0, None):
            with self.assertRaises(ValueError):
                cap.retained_frame(index)
        cap._error = OSError('disk')
        with self.assertRaisesRegex(RuntimeError, 'disk'):
            cap.retained_frame(7)

    def test_history_lookup_clears_binding_and_does_not_clear_signal_guard(self):
        capture = Mock()
        capture.retained_frame.return_value = Frame(7, 1., time.monotonic_ns(), 1, 1, b'abc',
                                                   time.monotonic_ns(), source_pts_gaps=2)
        state = BridgeState(SimpleNamespace(capture=capture, pad=Mock(), events=Mock()))
        observed = dict(index=9, captured=time.monotonic_ns())
        state.signal_blocked = True
        response, data = state.command('client', dict(op='retained_frame', index=7), observed)
        self.assertEqual(response['source_pts_gaps'], 2)
        self.assertNotIn('source_pts_gaps', response['frame'])
        self.assertEqual(data, b'abc')
        self.assertEqual(observed, {})
        self.assertTrue(state.signal_blocked)
        state.signal_blocked = False
        state.command('client', dict(op='acquire'), observed)
        with self.assertRaisesRegex(RuntimeError, 'fresh observation'):
            state.command('client', dict(op='send', frame_id=7, state=dict(lx=115)), observed)
        client = object.__new__(BridgeClient)
        client.request = Mock(return_value=(response, data))
        client.frame_id = 9
        self.assertEqual(client.retained_frame(7), capture.retained_frame.return_value)
        self.assertIsNone(client.frame_id)
        with self.assertRaisesRegex(ValueError, 'differs'):
            client.retained_frame(8)

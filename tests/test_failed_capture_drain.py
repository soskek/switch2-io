"""Logging failure stays failed while close still records/drains what it can."""
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import wave
import threading

from mac.audio_process import NativeAudioProcess
from mac.capture import Capture, CaptureConfig
import test_audio_process as audio_fixture


class FailedCaptureDrainTests(unittest.TestCase):
    def test_failed_event_callback_does_not_abandon_final_worker_statistics(self):
        def broken(*args, **kwargs): raise OSError('injected JSON log failure')
        audio = NativeAudioProcess('unused.wav', 'explicit', broken, broken)
        audio._closing = True
        audio._process = SimpleNamespace(stdout=object())
        stats = dict(samples=480, gaps=0, status_errors=0, actual_latency=.05,
                     first_capture_ns=1, callback_frames_min=480, callback_frames_max=480,
                     pending_write_blocks=0, published_samples=480)
        block = dict(index=0, source_pts_s=0., received_monotonic_ns=1,
                     capture_monotonic_ns=1, samples=480, channels=2, sample_rate=48000)
        messages = [({'kind':'event','event':'saved_segment','fields':{}},b''),
                    ({'kind':'block','block':block,'stats':stats},b'\0'*1920),
                    ({'kind':'finished','stats':stats,'error':None},b'')]
        with patch('mac.audio_process.read_message', side_effect=messages) as read:
            audio._receive()
        self.assertEqual(read.call_count, 3)
        self.assertEqual(audio.samples, 480)
        self.assertEqual(audio.pending_write_blocks, 0)
        self.assertEqual(audio.failed_or_suppressed_events, 1)
        self.assertEqual(audio.failed_or_suppressed_blocks, 1)
        with self.assertRaisesRegex(RuntimeError, 'JSON log failure'): audio.check()

    def test_secondary_worker_or_pipe_failure_survives_publication_failure(self):
        stats = dict(samples=480, gaps=0, status_errors=0, actual_latency=.05,
                     first_capture_ns=1, callback_frames_min=480, callback_frames_max=480)
        for truncated in (True, False):
            with self.subTest(truncated=truncated):
                audio = NativeAudioProcess('unused.wav', 'explicit', None, None)
                audio._publication_failed(OSError('first log failure'))
                audio._process = SimpleNamespace(stdout=object(), returncode=1)
                last = EOFError('pipe closed') if truncated else (
                    {'kind': 'finished', 'stats': stats, 'error': 'WAV drain failed'}, b'')
                with patch('mac.audio_process.read_message', side_effect=[
                        ({'kind': 'ready', 'stats': stats}, b''), last]):
                    audio._receive()
                result = audio.timing_diagnostics()
                self.assertEqual(result['finished_received'], not truncated)
                self.assertEqual(result['worker_returncode'], 1)
                self.assertEqual(result['receive_phase'], 'receive_failed' if truncated else 'finished')
                self.assertEqual(result['receive_error'], 'EOFError: pipe closed' if truncated else None)
                self.assertEqual(result['worker_final_error'], None if truncated else 'WAV drain failed')
                with self.assertRaisesRegex(RuntimeError, 'first log failure'):
                    audio.check()

    def test_live_child_publication_failure_stays_failed_but_final_wav_drains(self):
        with tempfile.TemporaryDirectory() as root:
            audio, _, _ = audio_fixture.AudioProcessTests().make_audio(root)
            fail = threading.Event(); failed = threading.Event()
            def publish(block):
                if fail.is_set():
                    failed.set()
                    raise OSError('injected PCM publication failure')
            audio.publish = publish
            audio.start(); fail.set()
            self.assertTrue(failed.wait(2))
            with self.assertRaisesRegex(RuntimeError, 'publication failure'): audio.check()
            with self.assertRaisesRegex(RuntimeError, 'publication failure'): audio.close()
            self.assertEqual(audio._process.returncode, 0)
            timing = audio.timing_diagnostics()
            self.assertTrue(timing['finished_received'])
            self.assertEqual(timing['worker_returncode'], 0)
            self.assertIsNone(timing['receive_error'])
            self.assertIsNone(timing['worker_final_error'])
            self.assertEqual(audio.pending_write_blocks, 0)
            with wave.open(str(Path(root)/'audio.wav')) as wav:
                self.assertGreater(wav.getnframes(), 0)
                self.assertEqual(wav.getnframes(), audio.samples)
            self.assertGreater(audio.failed_or_suppressed_samples, 0)
            self.assertIsNone(audio._thread)

    def test_failed_shutdown_events_still_save_failed_index_and_close_streams(self):
        for audio_close_fails in (False, True):
            with self.subTest(audio_close_fails=audio_close_fails), tempfile.TemporaryDirectory() as root:
                def events(*args, **kwargs): raise OSError('injected shutdown log failure')
                cap = Capture(root, CaptureConfig(synthetic=True, audio_device=None,
                    segment_seconds=30), events=events)
                streams = [io.BytesIO() for _ in range(3)]
                cap._process = SimpleNamespace(poll=lambda:0, returncode=0,
                    stdin=streams[0], stdout=streams[1], stderr=streams[2])
                cap._stderr_file = io.BytesIO()
                closed = []
                def close():
                    closed.append(True)
                    if audio_close_fails: raise OSError('injected audio close failure')
                cap._native_audio = SimpleNamespace(close=close, samples=480, gaps=0,
                    status_errors=0, requested_latency=.05, actual_latency=.05,
                    callback_frames_min=480, callback_frames_max=480,
                    timing_diagnostics=lambda:dict(pending_write_blocks=0))
                with patch('mac.capture.video_segments', return_value=[]):
                    with self.assertRaises(OSError): cap.close()
                self.assertEqual(closed, [True])
                self.assertTrue(all(s.closed for s in streams))
                index = json.loads((Path(root)/'recording.json').read_text())
                self.assertEqual(index['quality_status'], 'failed')
                self.assertIn('shutdown log failure', index['event_log_error'])
                self.assertEqual(index['audio_quality']['samples'],480)

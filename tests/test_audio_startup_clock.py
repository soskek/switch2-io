import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mac.capture import Capture, CaptureConfig
import test_audio_process as fixture_module


def startup_fixture(delay):
    return fixture_module.FIXTURE.replace(
        "self.callback=kwargs['callback']",f"time.sleep({delay}); self.callback=kwargs['callback']"
    ).replace('self.thread=threading.Thread', 'time.sleep(.02); self.thread=threading.Thread')


class AudioStartupClockTests(unittest.TestCase):
    def test_segment_journal_and_thread_have_separate_start_times_in_worker(self):
        fixture = fixture_module.FIXTURE.replace('from mac.audio_worker import', '''
from pathlib import Path
original_open = Path.open
def delayed_open(path, *args, **kwargs):
    if path.name == "audio.jsonl":
        time.sleep(.06)
    return original_open(path, *args, **kwargs)
Path.open = delayed_open
from mac.audio_worker import''')
        with tempfile.TemporaryDirectory() as tmp:
            audio, _, _ = fixture_module.AudioProcessTests().make_audio(tmp, fixture=fixture)
            audio.segment_seconds = 30
            audio.start()
            audio.close()
            stamps = audio.timing_diagnostics()['startup']['worker_stamps']
            self.assertGreaterEqual(stamps['journal_opened_ns']-stamps['journal_open_start_ns'], 50_000_000)
            order = ['file_open_start_ns', 'journal_open_start_ns', 'journal_opened_ns',
                     'finalizer_start_ns', 'finalizer_started_ns', 'threads_start_ns']
            self.assertEqual([stamps[key] for key in order], sorted(stamps[key] for key in order))

    def test_existing_journal_refusal_preserves_original_and_first_stamp(self):
        from mac.media_segments import WaveSegments
        with tempfile.TemporaryDirectory() as tmp:
            journal = Path(tmp)/'audio.jsonl'
            journal.write_bytes(b'existing')
            stamps = {}
            with self.assertRaises(FileExistsError):
                WaveSegments(tmp, 30, None, async_finalize=True, startup_clock=stamps)
            self.assertEqual(set(stamps), {'journal_open_start_ns'})
            self.assertEqual(journal.read_bytes(), b'existing')

    def test_finalizer_start_failure_closes_journal(self):
        from mac.media_segments import WaveSegments
        with tempfile.TemporaryDirectory() as tmp:
            stamps = {}
            with (Path(tmp)/'audio.jsonl').open('x') as journal:
                with patch.object(Path, 'open', return_value=journal), patch('threading.Thread.start', side_effect=RuntimeError('thread startup')):
                    with self.assertRaisesRegex(RuntimeError, 'thread startup'):
                        WaveSegments(tmp, 30, None, async_finalize=True, startup_clock=stamps)
                self.assertTrue(journal.closed)
            self.assertIn('journal_opened_ns', stamps)
            self.assertIn('finalizer_start_ns', stamps)
            self.assertNotIn('finalizer_started_ns', stamps)

    def test_measures_open_start_and_receipt_separately_on_real_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            audio,_,_=fixture_module.AudioProcessTests().make_audio(tmp,fixture=startup_fixture(.12))
            audio.start()
            audio.close()
            diag=audio.timing_diagnostics()
            stamps=diag['startup']['worker_stamps']
            self.assertGreaterEqual(stamps['file_open_start_ns']-stamps['stream_open_start_ns'],100_000_000)
            self.assertGreaterEqual(stamps['stream_started_ns']-stamps['stream_start_ns'],15_000_000)
            self.assertGreaterEqual(diag['startup']['ready_received_ns'],stamps['stream_started_ns'])
            self.assertEqual(diag['worker_returncode'],0)
            self.assertTrue(diag['finished_received'])

    def test_start_failure_before_video_keeps_final_worker_stats_in_failed_index(self):
        from mac.audio_process import NativeAudioProcess
        import sys
        # Ready arrives past the existing two seconds, with no intervening PCM.
        fixture=startup_fixture(2.15).replace('while not self.stop_event.is_set():','while False:')
        with tempfile.TemporaryDirectory() as tmp:
            cap=Capture(tmp,CaptureConfig(audio_device="capture",recording_relay=True,segment_seconds=30))
            def child(*args,**kw):
                return NativeAudioProcess(*args,**kw,_command=[sys.executable,'-c',fixture])
            with patch('mac.capture.list_devices',return_value={'video':[dict(index=0,name=cap.config.video_device)]}), patch('mac.capture.NativeAudioProcess',side_effect=child):
                with self.assertRaisesRegex(RuntimeError,'音声workerからの更新'):
                    cap.start()
            index=json.loads((Path(tmp)/'recording.json').read_text())
            self.assertEqual(index['quality_status'],'failed')
            d=index['audio_quality']['timing_diagnostics']
            self.assertIsNone(d['startup']['first_block_received_ns'])
            self.assertGreater(d['startup']['ready_received_ns']-d['startup']['config_sent_ns'],2_000_000_000)
            self.assertTrue(d['finished_received'])
            self.assertIsNotNone(d['worker_returncode'])
            self.assertIsNone(cap._process)

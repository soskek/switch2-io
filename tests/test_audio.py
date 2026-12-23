"""Inject an ADC timestamp gap and verify it cannot produce a successful run."""

from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
import wave

from mac.audio import NativeAudio


class AudioTests(unittest.TestCase):
    def test_disk_backlog_timeout_remains_failed_after_queue_clears(self):
        audio = NativeAudio('unused.wav', 'capture', lambda b: None, lambda *a, **k: None)
        audio._pending_writes[1] = time.monotonic()-6
        with self.assertRaisesRegex(RuntimeError, 'PCM disk write stalled'):
            audio.check()
        audio._pending_writes.clear()
        with self.assertRaisesRegex(RuntimeError, 'PCM disk write stalled'):
            audio.check()

    def test_variable_host_blocks_preserve_samples_and_patch_live_wav_header(self):
        sizes=[512]*94+[64]
        blocks=[]
        opened=[]
        class Stream:
            latency=.052
            def __init__(self,**kwargs):
                opened.append(kwargs)
                self.callback=kwargs['callback']
            def start(self):
                adc=time.monotonic()-sum(sizes)/48000
                for frames in sizes:
                    self.callback(bytes(frames*4),frames,
                                  SimpleNamespace(inputBufferAdcTime=adc,currentTime=time.monotonic()),'')
                    adc+=frames/48000
            def stop(self): pass
            def close(self): pass
        sd=SimpleNamespace(query_devices=lambda:[dict(name='capture',max_input_channels=2)],RawInputStream=Stream)
        with tempfile.TemporaryDirectory() as root,patch.dict(sys.modules,sounddevice=sd):
            path=Path(root)/'audio.wav'
            audio=NativeAudio(path,'capture',blocks.append,lambda *a,**k:None).start()
            try:
                deadline=time.monotonic()+1
                live_frames=0
                while time.monotonic()<deadline:
                    try:
                        with wave.open(str(path)) as live:
                            live_frames=live.getnframes()
                    except (EOFError,wave.Error):
                        pass
                    if live_frames>=48000: break
                    time.sleep(.005)
                self.assertGreaterEqual(live_frames,48000)
            finally:
                audio.close()
            self.assertEqual(opened[0]['blocksize'],0)
            self.assertEqual(audio.actual_latency,.052)
            self.assertEqual((audio.callback_frames_min,audio.callback_frames_max),(64,512))
            self.assertEqual(sum(block.samples for block in blocks),sum(sizes))
            with wave.open(str(path)) as complete:
                self.assertEqual(complete.getnframes(),sum(sizes))

    def test_adc_gap_is_reported_and_recording_retains_raw_samples(self):
        blocks, events = [], []

        class Stream:
            def __init__(self, **kwargs):
                self.callback = kwargs["callback"]

            def start(self):
                now = time.monotonic()
                for offset in (0, .01, .03):  # One missing 10 ms interval.
                    self.callback(b"\x01\x00" * 960, 480,
                                  SimpleNamespace(inputBufferAdcTime=now + offset,
                                                  currentTime=time.monotonic()), "")

            def stop(self):
                pass

            def close(self):
                pass

        sd = SimpleNamespace(query_devices=lambda: [dict(name="capture", max_input_channels=2)],
                             RawInputStream=Stream)
        with tempfile.TemporaryDirectory() as root, patch.dict(sys.modules, sounddevice=sd):
            path = Path(root) / "audio.wav"
            audio = NativeAudio(path, "capture", blocks.append,
                                lambda event, **fields: events.append((event, fields)))
            audio.start()
            with self.assertRaisesRegex(RuntimeError, "gaps=1"):
                audio.close()
            with wave.open(str(path)) as recorded:
                self.assertEqual(recorded.getnframes(), 1440)
            self.assertEqual(len(blocks), 3)
            gaps = [fields for event, fields in events if event == "audio_gap"]
            self.assertEqual(len(gaps), 1)
            self.assertAlmostEqual(gaps[0]["gap_s"], .01)

    def test_missing_capture_device_never_opens_builtin_microphone(self):
        def unexpected_open(**kwargs):
            self.fail("No input stream should open for a missing named device")

        sd = SimpleNamespace(query_devices=lambda: [dict(name="Mac microphone", max_input_channels=2)],
                             RawInputStream=unexpected_open)
        with patch.dict(sys.modules, sounddevice=sd):
            with self.assertRaises(ValueError):
                NativeAudio("unused.wav", "UGREEN 15389", None, None).start()

    def test_device_stop_failure_still_closes_stream_and_finishes_queued_audio(self):
        closed = []
        class Stream:
            def __init__(self, **kwargs):
                self.callback = kwargs["callback"]
            def start(self):
                now = time.monotonic()
                self.callback(b"\x01\x00"*960, 480,
                              SimpleNamespace(inputBufferAdcTime=now, currentTime=now), "")
            def stop(self):
                raise OSError("device unplugged")
            def close(self):
                closed.append(True)
        sd = SimpleNamespace(query_devices=lambda: [dict(name="capture", max_input_channels=2)], RawInputStream=Stream)
        with tempfile.TemporaryDirectory() as root, patch.dict(sys.modules, sounddevice=sd):
            path = Path(root)/"audio.wav"
            audio = NativeAudio(path, "capture", lambda block: None, lambda *a, **k: None).start()
            with self.assertRaisesRegex(RuntimeError, "device unplugged"):
                audio.close()
            self.assertEqual(closed, [True])
            self.assertIsNone(audio._thread)
            with wave.open(str(path)) as recorded:
                self.assertEqual(recorded.getnframes(), 480)

    def test_stalled_audio_callbacks_fail_health_check_and_still_close_recording(self):
        closed = []
        class Stream:
            def __init__(self, **kwargs): self.callback = kwargs["callback"]
            def start(self):
                now = time.monotonic()
                self.callback(bytes(1920), 480, SimpleNamespace(inputBufferAdcTime=now,currentTime=now), "")
            def stop(self): pass
            def close(self): closed.append(True)
        sd = SimpleNamespace(query_devices=lambda: [dict(name="capture",max_input_channels=2)],RawInputStream=Stream)
        with tempfile.TemporaryDirectory() as root, patch.dict(sys.modules,sounddevice=sd):
            path=Path(root)/"audio.wav"
            audio=NativeAudio(path,"capture",lambda block:None,lambda *a,**k:None).start()
            with patch("mac.audio.time.monotonic_ns",return_value=audio._last_callback_ns+600_000_000):
                with self.assertRaisesRegex(RuntimeError,"更新が止まり"):
                    audio.check()
            with self.assertRaisesRegex(RuntimeError,"更新が止まり"):
                audio.close()
            self.assertEqual(closed,[True])
            self.assertIsNone(audio._thread)
            with wave.open(str(path)) as recorded:
                self.assertEqual(recorded.getnframes(),480)


if __name__ == "__main__":
    unittest.main()

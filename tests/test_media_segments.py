"""Rotation must preserve every sample and encoded frame across file seams."""

import json
from pathlib import Path
import subprocess
import threading
import tempfile
import time
import unittest
import wave
from unittest.mock import patch

from mac.capture import CaptureConfig, find_ffmpeg
from mac.media_segments import WaveSegments, audio_interval
from mac.session import Session


class SegmentTests(unittest.TestCase):
    def test_buffered_live_wav_header_and_pcm_are_readable_at_one_second(self):
        with tempfile.TemporaryDirectory() as root:
            writer = WaveSegments(root, 30, lambda *a, **k: None, async_finalize=True)
            pcm = bytes(range(256))*750  # Exactly 48000 stereo samples.
            try:
                for offset in range(0, len(pcm), 4096*4):
                    writer.write(pcm[offset:offset+4096*4],
                                 123_000_000_000+round(offset/4/48000*1e9))
                with wave.open(str(Path(root)/'audio-000000.wav')) as stream:
                    self.assertEqual(stream.getnframes(), 48000)
                    self.assertEqual(stream.readframes(48000), pcm)
            finally:
                writer.close()

    def test_async_finalization_keeps_order_and_exact_pcm_while_fsync_is_blocked(self):
        entered, release = threading.Event(), threading.Event()
        original = WaveSegments._commit
        def delayed(writer, file, stream, info):
            entered.set()
            release.wait(2)
            return original(writer, file, stream, info)
        with tempfile.TemporaryDirectory() as root, patch.object(WaveSegments, '_commit', delayed):
            writer = WaveSegments(root, 1, lambda *a, **k: None, async_finalize=True)
            data = bytes(range(256))*1600
            try:
                writer.write(data[:48000*4], 123_000_000_000)
                self.assertTrue(entered.wait(1))
                writer.write(data[48000*4:], 124_000_000_000)
                self.assertEqual(writer.index, 2)
                self.assertEqual((Path(root)/'audio.jsonl').read_text(), '')
                writer.check()
            finally:
                release.set()
                # Wait for one bounded slot before handing off the partial tail.
                deadline = time.monotonic()+2
                while len(writer._pending) == 2 and time.monotonic() < deadline:
                    time.sleep(.005)
                writer.close()
            restored = bytearray()
            for part in sorted(Path(root).glob('audio-*.wav')):
                with wave.open(str(part)) as stream:
                    restored.extend(stream.readframes(stream.getnframes()))
            self.assertEqual(restored, data)
            rows = [json.loads(s) for s in (Path(root)/'audio.jsonl').read_text().splitlines()]
            self.assertEqual([r['samples'] for r in rows], [48000, 48000, 6400])
            self.assertFalse(writer._finalizer.is_alive())

    def test_async_finalization_failure_cannot_publish_a_successful_segment(self):
        with tempfile.TemporaryDirectory() as root, patch('mac.media_segments.os.fsync', side_effect=OSError('disk failure')):
            writer = WaveSegments(root, 1, lambda *a, **k: None, async_finalize=True)
            writer.write(bytes(48000*4), 123_000_000_000)
            with self.assertRaisesRegex(RuntimeError, 'finalization failed'):
                writer.close()
            self.assertEqual((Path(root)/'audio.jsonl').read_text(), '')
            self.assertTrue((Path(root)/'audio-000000.wav').exists())
            self.assertFalse(writer._finalizer.is_alive())

    def test_async_finalization_queue_is_bounded_and_overflow_remains_failed(self):
        entered, release = threading.Event(), threading.Event()
        original = WaveSegments._commit
        def delayed(writer, file, stream, info):
            entered.set(); release.wait(2)
            return original(writer, file, stream, info)
        with tempfile.TemporaryDirectory() as root, patch.object(WaveSegments, '_commit', delayed):
            writer = WaveSegments(root, 1, lambda *a, **k: None, async_finalize=True)
            try:
                writer.write(bytes(48000*4), 123_000_000_000)
                self.assertTrue(entered.wait(1))
                writer.write(bytes(48000*4), 124_000_000_000)
                with self.assertRaisesRegex(RuntimeError, 'queue is full'):
                    writer.write(bytes(48000*4), 125_000_000_000)
                self.assertEqual(len(writer._pending), 2)
            finally:
                release.set()
                deadline = time.monotonic()+2
                while len(writer._pending) == 2 and time.monotonic() < deadline:
                    time.sleep(.005)
                with self.assertRaisesRegex(RuntimeError, 'finalization failed'):
                    writer.close()
            self.assertFalse(writer._finalizer.is_alive())

    def test_wave_rotation_splits_a_block_without_losing_or_repeating_samples(self):
        with tempfile.TemporaryDirectory() as root:
            events = []
            writer = WaveSegments(root, 1, lambda event, **fields: events.append(fields))
            data = bytes(range(256))*1600  # 102400 stereo samples, crosses two seams.
            writer.write(data, 123_000_000_000)
            writer.close()
            samples, restored = [], bytearray()
            for path in sorted(Path(root).glob("audio-*.wav")):
                with wave.open(str(path)) as stream:
                    samples.append(stream.getnframes())
                    restored.extend(stream.readframes(stream.getnframes()))
            self.assertEqual(samples, [48000, 48000, 6400])
            self.assertEqual(restored, data)
            self.assertEqual(len(events), 3)
            rows = [json.loads(line) for line in (Path(root)/"audio.jsonl").read_text().splitlines()]
            self.assertEqual(rows[1]["first_capture_monotonic_ns"], rows[0]["end_capture_monotonic_ns"])
            self.assertEqual(rows[2]["first_capture_monotonic_ns"], rows[1]["end_capture_monotonic_ns"])
            output = Path(root)/"interval.wav"
            audio_interval(root, rows, 123_500_000_000, 72000, output)
            with wave.open(str(output)) as interval:
                self.assertEqual(interval.readframes(72000), data[24000*4:96000*4])

    def test_video_rotation_keeps_one_capture_and_all_frame_ids(self):
        binary = find_ffmpeg()
        cfg = CaptureConfig(synthetic=True, encoder="libx264", width=320, height=180, fps=20,
                            observation_width=160, observation_height=90, fragmented=True, segment_seconds=1)
        with tempfile.TemporaryDirectory() as root:
            with Session(root=root, config=cfg) as session:
                frame = session.observe()
                deadline = time.monotonic()+2.2
                while time.monotonic() < deadline:
                    frame = session.observe(after_index=frame.index)
            index = json.loads((session.directory/"recording.json").read_text())
            parts = index["video"]
            self.assertGreaterEqual(len(parts), 3)
            self.assertAlmostEqual(parts[0]["source_start_s"], 0, places=2)
            for before, after in zip(parts, parts[1:]):
                self.assertAlmostEqual(before["source_end_s"], after["source_start_s"], places=5)
            total = 0
            for part in parts:
                decoded = subprocess.run([binary, "-v", "error", "-i", str(session.directory/"segments"/part["path"]),
                    "-map", "0:v:0", "-pix_fmt", "rgb24", "-f", "rawvideo", "-"],
                    capture_output=True, check=True, timeout=10)
                self.assertEqual(len(decoded.stdout) % (320*180*3), 0)
                total += len(decoded.stdout)//(320*180*3)
            self.assertEqual(total, session.capture.frames_received)
            events = [json.loads(line) for line in (session.directory/"events.jsonl").read_text().splitlines()]
            self.assertEqual(sum(e["event"]=="capture_started" for e in events), 1)
            self.assertEqual([e["frame_id"] for e in events if e["event"]=="frame"], list(range(total)))


if __name__ == "__main__":
    unittest.main()

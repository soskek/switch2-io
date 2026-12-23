"""Readback must fail on corrupt/truncated media and missing capture events."""

import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
import wave

from mac.capture import CaptureConfig, find_ffmpeg
from mac.session import Session
from mac.verify_recording import decode_video, verify
from mac.media_segments import mux_recording


class VerifyRecordingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temporary.cleanup)
        config = CaptureConfig(synthetic=True, encoder="libx264", width=160, height=90, fps=20,
                               observation_width=160, observation_height=90, segment_seconds=1)
        executable=find_ffmpeg()
        original_popen=subprocess.Popen
        def finite_sources(command,*args,**kwargs):
            command=[value.replace('[out0]', ':duration=1.6[out0]').replace('[out1]', ':duration=1.6[out1]')
                     if value.startswith('testsrc2=') else value for value in command]
            return original_popen(command,*args,**kwargs)
        # End both generators at EOF inside the second segment so all readback
        # tests share the same media, regardless of the host's timing.
        with patch('mac.capture.find_ffmpeg',return_value=executable), \
                patch('mac.capture.subprocess.Popen',side_effect=finite_sources):
            with Session(root=cls.temporary.name, config=config) as session:
                session.capture._process.wait(timeout=10)
        cls.source = session.directory

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)/"recording"
        shutil.copytree(self.source, self.directory)

    def rewrite(self, name, update):
        path = self.directory/name
        value = json.loads(path.read_text())
        update(value)
        path.write_text(json.dumps(value))

    def test_one_frame_tail_without_required_audio_stays_failed(self):
        path = self.directory / "tail.mp4"
        subprocess.run([find_ffmpeg(), "-nostdin", "-v", "error", "-f", "lavfi",
                        "-i", "testsrc2=size=160x90:rate=20", "-frames:v", "1", "-an",
                        "-c:v", "libx264", str(path)], check=True)
        self.assertEqual(decode_video(path, .05), 1)
        with self.assertRaisesRegex(ValueError, "decode failed"):
            decode_video(path, .05, embedded_audio=True)

    def test_decoded_frames_match_and_corrupt_video_is_rejected(self):
        result = verify(self.directory)
        self.assertEqual(result["status"], "verified")
        self.assertEqual(result["decoded_video_frames"], result["counts"]["frames"])
        self.assertGreaterEqual(len(result["video"]), 2)
        path = self.directory/"segments"/result["video"][0]["path"]
        path.write_bytes(b"corrupt MP4")
        with self.assertRaisesRegex(ValueError, "decode failed"):
            verify(self.directory)

    def test_video_decode_preserves_subframe_pts_instead_of_rounding_to_nominal_fps(self):
        path=self.directory/'jittered.mp4'
        subprocess.run([find_ffmpeg(),'-nostdin','-v','error','-f','lavfi',
            '-i','testsrc2=size=160x90:rate=60:duration=8',
            '-vf',r'settb=1/60000,setpts=N*1000-if(eq(N\,360)\,600\,0)',
            '-c:v','libx264','-preset','ultrafast','-bf','0','-enc_time_base:v','filter',
            '-fps_mode','passthrough','-video_track_timescale','60000',str(path)],
            capture_output=True,check=True,timeout=10)
        # Rounding to a 1/60 output timebase produces duplicate DTS at frame 360.
        self.assertEqual(decode_video(path,8),480)

    def test_source_gap_report_uses_the_capture_log_and_keeps_unmatched_frames_unresolved(self):
        path = self.directory/"events.jsonl"
        events = [json.loads(line) for line in path.read_text().splitlines()]
        index = next(i for i,event in enumerate(events) if event["event"] == "frame" and event["frame_id"] == 2)
        events.insert(index, dict(event="video_gap", frame_id=2, source_interval_s=.2))
        events.append(dict(event="video_gap", frame_id=sum(event["event"] == "frame" for event in events),
                           source_interval_s=.3))
        path.write_text("".join(json.dumps(event)+"\n" for event in events))
        report = verify(self.directory)
        self.assertEqual(report["status"], "verified")
        gaps = report["source_pts_gap_log"]
        self.assertEqual(gaps["events"], 2)
        first, pending = gaps["recent"]
        self.assertEqual(first["source_interval_s"], .2)
        self.assertEqual(first["before"]["frame_id"], 1)
        self.assertEqual(first["after"]["frame_id"], 2)
        self.assertEqual(first["after"]["source_pts_s"], events[index+1]["source_pts_s"])
        self.assertIsNone(pending["after"])

    def test_refuses_unfinished_quality_failed_and_missing_events(self):
        self.rewrite("session.json", lambda value:value.update(status="recording"))
        (self.directory/'recording.json').rename(self.directory/'pending-index.json')
        with self.assertRaisesRegex(ValueError, "not completed"):
            verify(self.directory)

        (self.directory/'pending-index.json').rename(self.directory/'recording.json')
        self.rewrite("session.json", lambda value:value.update(status="completed"))
        self.rewrite("recording.json", lambda value:value.update(quality_status="failed"))
        with self.assertRaisesRegex(ValueError, "quality"):
            verify(self.directory)
        self.rewrite("recording.json", lambda value:value.update(quality_status="passed"))
        path = self.directory/"events.jsonl"
        events = [json.loads(line) for line in path.read_text().splitlines()]
        events = [event for event in events if not (event["event"]=="frame" and event["frame_id"]==1)]
        path.write_text("".join(json.dumps(event)+"\n" for event in events))
        with self.assertRaisesRegex(ValueError, "frame IDs"):
            verify(self.directory)

    def test_failed_session_or_undrained_log_cannot_be_verified_or_muxed(self):
        original = json.loads((self.directory/'session.json').read_text())
        for change in (dict(status='failed', error='injected failure'),
                       dict(event_log_quality=dict(error='disk failure', pending_records=0)),
                       dict(event_log_quality=dict(error=None, pending_records=1)),
                       dict(video_quality=dict(stderr_log=dict(error='raw log failure', pending_records=0))),
                       dict(video_quality=dict(stderr_log=dict(error=None, pending_records=1)))):
            with self.subTest(change=change):
                self.rewrite('session.json', lambda value:value.update(original, **change))
                with self.assertRaises(ValueError):
                    verify(self.directory)
                with self.assertRaisesRegex(ValueError, 'not completed'):
                    mux_recording(self.directory, self.directory/'forbidden-mux')
                self.assertFalse((self.directory/'forbidden-mux').exists())
                self.assertTrue((self.directory/'segments').is_dir())

    def add_native_audio(self):
        path = self.directory/"events.jsonl"
        events = [json.loads(line) for line in path.read_text().splitlines()]
        samples = sum(event["samples"] for event in events if event["event"]=="audio")
        target = self.directory/"segments/audio-000000.wav"
        with wave.open(str(target), "wb") as stream:
            stream.setparams((2,2,48000,0,"NONE","not compressed"))
            stream.writeframes(b"\x01\0\x02\0"*samples)
        part = dict(path=target.name,samples=samples,sample_rate=48000,channels=2,
                    first_capture_monotonic_ns=1_000_000_000,
                    end_capture_monotonic_ns=1_000_000_000+round(samples/48000*1e9))
        (self.directory/"segments/audio.jsonl").write_text(json.dumps(part)+"\n")
        quality = dict(samples=samples,gaps=0,status_errors=0)
        self.rewrite("session.json", lambda value:value.update(audio_quality=quality))
        self.rewrite("recording.json", lambda value:value.update(audio_index="segments/audio.jsonl",audio_quality=quality))
        return target, samples

    def test_reads_pcm_payload_instead_of_trusting_wav_header(self):
        path, samples = self.add_native_audio()
        result = verify(self.directory)
        self.assertEqual(result["stored_pcm_samples"],samples)
        with path.open("r+b") as stream:
            stream.truncate(path.stat().st_size-400)
        with self.assertRaisesRegex(ValueError, "truncated"):
            verify(self.directory)

    def test_inspection_retains_failed_quality_despite_intact_media(self):
        self.add_native_audio()
        self.rewrite("session.json",lambda value:value.update(status="failed",cleanup_errors=["audio gap"]))
        self.rewrite("recording.json",lambda value:value.update(quality_status="failed"))
        result=verify(self.directory,inspect_failed=True)
        self.assertEqual(result["status"],"failed")
        self.assertEqual(result["media_payload_status"],"verified")
        self.assertGreater(len(result["quality_issues"]),0)

    def test_legacy_completed_recording_with_uart_failure_is_not_verified(self):
        path = self.directory/"events.jsonl"
        clean = path.read_text()
        refused = dict(event="controller_send", transport="uart", success=False,
                       delivery="pico_rejected", receipt=dict(result=1, usb_ready=False))
        for event in (refused, dict(event="controller_transport_failure", transport="uart"),
                      dict(event="human_station_input", record=refused),
                      dict(event="client_event", name="controller_send", fields=refused)):
            with self.subTest(event=event):
                path.write_text(clean + json.dumps(event) + "\n")
                with self.assertRaisesRegex(ValueError, "UART"):
                    verify(self.directory)
                result = verify(self.directory, inspect_failed=True)
                self.assertEqual(result["status"], "failed")
                self.assertEqual(result["media_payload_status"], "verified")

    def test_counts_forwarded_input_and_refuses_missing_or_unsafe_parts(self):
        with (self.directory/"events.jsonl").open("a") as stream:
            stream.write(json.dumps(dict(event="client_event",name="controller_send"))+"\n")
        self.assertEqual(verify(self.directory)["counts"]["forwarded_controller_sends"],1)
        self.rewrite("recording.json", lambda value:value["video"][0].update(path="../session.json"))
        with self.assertRaisesRegex(ValueError, "part name"):
            verify(self.directory)

    def test_timing_faults_remain_failed_even_when_every_payload_decodes(self):
        self.rewrite("recording.json", lambda value:value["video"][1].update(
            source_start_s=value["video"][1]["source_start_s"]-.0166))
        with self.assertRaisesRegex(ValueError, "discontinuous"):
            verify(self.directory)
        report = verify(self.directory, inspect_failed=True)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["media_payload_status"], "verified")
        self.assertEqual(report["decoded_video_frames"], report["counts"]["frames"])
        destination = self.directory/"must-not-exist"
        with self.assertRaisesRegex(ValueError, "timing"):
            mux_recording(self.directory, destination)
        self.assertFalse(destination.exists())

    def test_logged_dts_corrections_are_not_hidden_by_a_continuous_index(self):
        with (self.directory/"ffmpeg.log").open("a") as stream:
            stream.write("[vost] Non-monotonic DTS; previous: 120, current: 120\n")
        with self.assertRaisesRegex(ValueError, "timestamp correction"):
            verify(self.directory)
        report = verify(self.directory, inspect_failed=True)
        self.assertEqual(report["status"], "failed")
        self.assertTrue(any("timestamp correction" in issue for issue in report["quality_issues"]))
        with self.assertRaisesRegex(ValueError, "timing"):
            mux_recording(self.directory, self.directory/"must-not-exist")


if __name__ == "__main__":
    unittest.main()

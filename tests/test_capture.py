"""Stream boundaries and a real FFmpeg synthetic A/V round trip."""

import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from mac.audio import AudioBlock
from mac.capture import Capture, CaptureConfig, Frame, find_ffmpeg, frame_metadata, read_exact
from mac.session import Session


class StreamTests(unittest.TestCase):
    def test_audio_stop_order_preserves_healthy_tail_and_stops_failed_producer_early(self):
        for failed, request_failed in ((False,False),(True,False),(True,True)):
            with self.subTest(failed=failed,request_failed=request_failed),tempfile.TemporaryDirectory()as root:
                path=Path(root);(path/'segments').mkdir()
                (path/'segments/video.csv').write_text('video-000000.mp4,0,1\n')
                (path/'segments/video-000000.mp4').write_bytes(b'unchanged')
                calls=[]
                def stop():
                    calls.append('audio_stop')
                    if request_failed:raise OSError('request failed')
                def wait(timeout):
                    self.assertEqual(calls,['audio_stop']if failed else[]);calls.append('video_wait')
                    process.returncode=0
                process=SimpleNamespace(poll=lambda:None,wait=wait,returncode=None,
                    stdin=io.BytesIO(),stdout=io.BytesIO(),stderr=io.BytesIO())
                capture=Capture(path,CaptureConfig(segment_seconds=1))
                capture._process=process;capture._stderr_file=io.StringIO()
                if failed:capture._error=RuntimeError('existing capture failure')
                capture._native_audio=SimpleNamespace(request_stop=stop,
                    close=lambda:calls.append('audio_wait'),samples=480,gaps=0,status_errors=0,
                    requested_latency=.05,actual_latency=.05,callback_frames_min=480,callback_frames_max=480)
                if request_failed:
                    with self.assertRaisesRegex(OSError,'request failed'):capture.close()
                elif failed:
                    with self.assertRaises(RuntimeError):capture.close()
                else:capture.close()
                self.assertEqual(calls,['audio_stop','video_wait','audio_wait']if failed else
                                 ['video_wait','audio_stop','audio_wait'])
                index=json.loads((path/'recording.json').read_text())
                self.assertEqual(index['quality_status'],'failed'if failed else'passed')
                shut=index['video_quality']['shutdown']
                self.assertEqual(shut['audio_stop_mode'],'failed_before_video_wait'if failed else'healthy_after_video_wait')
                if failed:self.assertLessEqual(shut['audio_stop_request_ns'],shut['video_wait_start_ns'])
                else:self.assertGreaterEqual(shut['audio_stop_request_ns'],shut['video_wait_end_ns'])

    def test_healthy_video_tail_keeps_real_audio_child_producing_and_interval_complete(self):
        from tests.test_audio_process import FIXTURE
        from mac.audio_process import NativeAudioProcess
        from mac.media_segments import audio_interval
        import sys
        with tempfile.TemporaryDirectory()as root:
            path=Path(root);parts=path/'segments';parts.mkdir();blocks=[]
            audio=NativeAudioProcess(parts/'audio.wav','capture',blocks.append,
                lambda *args,**kw:None,segment_seconds=1,
                _command=[sys.executable,'-c',FIXTURE])
            audio.start()
            deadline=time.monotonic()+2
            while len(blocks)<4 and time.monotonic()<deadline:time.sleep(.005)
            self.assertGreaterEqual(len(blocks),4)
            target=len(blocks)+12
            process=SimpleNamespace(poll=lambda:None,returncode=None,stdin=io.BytesIO(),
                                    stdout=io.BytesIO(),stderr=io.BytesIO())
            def wait(timeout):
                deadline=time.monotonic()+2
                while len(blocks)<target and time.monotonic()<deadline:time.sleep(.005)
                self.assertGreaterEqual(len(blocks),target,'audio stopped before final video interval')
                process.returncode=0
            process.wait=wait
            capture=Capture(path,CaptureConfig(segment_seconds=1));capture._process=process
            capture._stderr_file=io.StringIO();capture._native_audio=audio
            try:capture.close()
            finally:audio.close()
            rows=[json.loads(line)for line in(parts/'audio.jsonl').read_text().splitlines()]
            output=path/'interval.wav'
            audio_interval(parts,rows,rows[0]['first_capture_monotonic_ns'],target*480,output)
            import wave
            with wave.open(str(output))as file:self.assertEqual(file.getnframes(),target*480)
            self.assertEqual(audio.pending_write_blocks,0)
            self.assertEqual(audio.samples,sum(b.samples for b in blocks))

    def test_log_health_failure_at_close_stops_audio_early_and_keeps_failed_index(self):
        class FailedEvents:
            def check(self):raise OSError('existing log failure')
            def __call__(self,*args,**kw):pass
        with tempfile.TemporaryDirectory()as root:
            path=Path(root);(path/'segments').mkdir();calls=[]
            def wait(timeout):
                self.assertEqual(calls,['audio_stop']);process.returncode=0
            process=SimpleNamespace(poll=lambda:None,wait=wait,returncode=None,
                stdin=io.BytesIO(),stdout=io.BytesIO(),stderr=io.BytesIO())
            capture=Capture(path,CaptureConfig(segment_seconds=1));capture._process=process
            capture._stderr_file=io.StringIO();capture.events=FailedEvents()
            capture._native_audio=SimpleNamespace(request_stop=lambda:calls.append('audio_stop'),
                close=lambda:None,samples=480,gaps=0,status_errors=0,requested_latency=.05,
                actual_latency=.05,callback_frames_min=480,callback_frames_max=480)
            with self.assertRaises(RuntimeError):capture.close()
            self.assertEqual(json.loads((path/'recording.json').read_text())['quality_status'],'failed')

    def test_raw_log_close_failure_keeps_failed_segment_index_and_original_media(self):
        class FailedLog:
            def close(self):
                raise OSError('injected raw log close failure')
            def diagnostics(self):
                return dict(error='injected raw log close failure', pending_records=1)
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            (path/'segments').mkdir()
            (path/'segments/media.csv').write_text('media-000000.mp4,0,1\n')
            raw = path/'segments/media-000000.mp4'
            raw.write_bytes(b'preserved raw media')
            capture = Capture(path, CaptureConfig(synthetic=True, audio_device=None, segment_seconds=1))
            capture._process = SimpleNamespace(poll=lambda:0, returncode=0,
                stdin=io.BytesIO(), stdout=io.BytesIO(), stderr=io.BytesIO())
            capture._stderr_file = FailedLog()
            with self.assertRaisesRegex(OSError, 'raw log close failure'):
                capture.close()
            index = json.loads((path/'recording.json').read_text())
            self.assertEqual(index['quality_status'], 'failed')
            self.assertEqual(index['video_quality']['stderr_log']['pending_records'], 1)
            self.assertEqual(raw.read_bytes(), b'preserved raw media')

    def test_stderr_does_not_read_each_metadata_character_separately(self):
        line=b'[showinfo] n:0 pts:0 pts_time:0 fmt:rgb24 s:160x90 [ashowinfo] n:0 pts:0 pts_time:0 fmt:s16 channels:2 rate:48000 nb_samples:480\n'
        payload=line*200
        class Counted(io.RawIOBase):
            def __init__(self):self.position=0;self.read_calls=0
            def readable(self):return True
            def readinto(self,buffer):
                self.read_calls+=1
                count=min(len(buffer),len(payload)-self.position)
                buffer[:count]=payload[self.position:self.position+count]
                self.position+=count
                return count
        raw=Counted();capture=Capture('unused')
        capture._process=SimpleNamespace(stderr=raw)
        capture._stderr_file=io.StringIO()
        capture._read_stderr()
        self.assertEqual(capture._stderr_file.getvalue(),payload.decode())
        self.assertLess(raw.read_calls,16)
        for _ in range(200):
            self.assertEqual(capture._video_meta.get_nowait(),(0,0.))
            self.assertEqual(capture._audio_meta.get_nowait(),(0,0.,480))
        self.assertIsNone(capture._video_meta.get_nowait())
        self.assertIsNone(capture._audio_meta.get_nowait())

    def test_stderr_publishes_one_small_line_before_pipe_eof_or_buffer_fill(self):
        read_fd,write_fd=os.pipe()
        reader=os.fdopen(read_fd,'rb',buffering=0)
        writer=os.fdopen(write_fd,'wb',buffering=0)
        capture=Capture('unused')
        capture._process=SimpleNamespace(stderr=reader)
        capture._stderr_file=io.StringIO()
        worker=threading.Thread(target=capture._read_stderr)
        worker.start()
        line=b'n:0 pts:0 pts_time:0 fmt:rgb24 s:160x90\n'
        try:
            writer.write(line)
            self.assertEqual(capture._video_meta.get(timeout=1),(0,0.))
            self.assertTrue(worker.is_alive())  # The producer has not closed.
            self.assertEqual(capture._stderr_file.getvalue(),line.decode())
        finally:
            writer.close();worker.join(timeout=2);reader.close()
        self.assertFalse(worker.is_alive())

    def test_timestamp_correction_stops_capture_and_keeps_raw_evidence(self):
        events=[]
        capture=Capture('unused',events=lambda name,**fields:events.append((name,fields)))
        warning=b'[rawvideo] non monotonically increasing dts 12 >= 12[vost] Non-monotonic DTS\n'
        capture._process=SimpleNamespace(stderr=io.BytesIO(warning))
        capture._stderr_file=io.StringIO()
        capture._guard(capture._read_stderr, ())
        self.assertIsInstance(capture._error,RuntimeError)
        self.assertEqual(capture._stderr_file.getvalue(),warning.decode())
        self.assertEqual(capture.quality_snapshot()['video']['timestamp_warnings'],2)
        self.assertEqual(events,[('video_timestamp_warning',dict(count=2))])
        self.assertIsNone(capture._video_meta.get_nowait())

    def test_quality_snapshot_exposes_live_audio_gaps_without_claiming_source_completeness(self):
        capture=Capture('unused')
        capture._native_audio=SimpleNamespace(samples=48000,gaps=1,status_errors=0,
            requested_latency=.05,actual_latency=.05,recording_backend='isolated_portaudio_process')
        snapshot=capture.quality_snapshot()
        self.assertEqual(snapshot['audio']['gaps'],1)
        self.assertIsNone(capture.audio_quality)  # Final manifest is not needed for a live check.
        self.assertFalse(snapshot['source_frames_complete_verified'])
        snapshot['video']['source_pts_gaps']=999
        self.assertEqual(capture.video_quality['source_pts_gaps'],0)

    def test_interleaved_ffmpeg_log_messages_do_not_mix_video_and_audio_metadata(self):
        video='n:   2 pts:   100 pts_time:0.1 duration:50 fmt:rgb24 s:160x90 '
        audio='n:4 pts:4096 pts_time:0.085333 fmt:s16 channels:2 rate:48000 nb_samples:1024 '
        line='[Parsed_showinfo_1] color_range:unknown [Parsed_ashowinfo_1] '+audio+'[Parsed_showinfo_1] '+video
        self.assertEqual(frame_metadata(line),[('audio',4,.085333,1024),('video',2,.1,None)])
        self.assertEqual(frame_metadata(video),[('video',2,.1,None)])
        self.assertEqual(frame_metadata('  Stream #0:0'+audio),[('audio',4,.085333,1024)])
        self.assertEqual(frame_metadata('[Parsed_showinfo_1] other log with pts_time:0.1'),[])
        with self.assertRaisesRegex(RuntimeError,'ヘッダ'):
            frame_metadata('n:2 pts:100 pts_time:0.1 missing frame fields')

    def test_missing_audio_metadata_cannot_shift_pcm_to_the_next_block(self):
        capture=Capture('unused')
        with self.assertRaisesRegex(RuntimeError,'番号'):
            capture._publish_audio(AudioBlock(1,.01,time.monotonic_ns(),480,bytes(1920)))
        self.assertEqual(capture.audio_blocks_received,0)

    def test_failed_audio_keeps_segment_index_and_mux_refuses_to_claim_good_quality(self):
        from mac.media_segments import mux_recording
        def failed_close(): raise RuntimeError('audio gap')
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)
            (path/'segments').mkdir()
            (path/'segments/video.csv').write_text('video-000000.mp4,0,1\n')
            raw=path/'segments/video-000000.mp4'
            raw.write_bytes(b'preserved raw recording')
            capture=Capture(path,CaptureConfig(segment_seconds=1))
            capture._process=SimpleNamespace(poll=lambda:0,returncode=0,
                stdin=io.BytesIO(),stdout=io.BytesIO(),stderr=io.BytesIO())
            capture._stderr_file=io.StringIO()
            capture._native_audio=SimpleNamespace(close=failed_close,samples=48000,gaps=1,status_errors=0,
                requested_latency=.05,actual_latency=.05,callback_frames_min=512,callback_frames_max=512)
            with self.assertRaisesRegex(RuntimeError,'audio gap'):
                capture.close()
            index=json.loads((path/'recording.json').read_text())
            self.assertEqual(index['quality_status'],'failed')
            self.assertEqual(index['audio_quality']['gaps'],1)
            self.assertEqual(raw.read_bytes(),b'preserved raw recording')
            with self.assertRaisesRegex(ValueError,'quality'):
                mux_recording(path,path/'muxed')
            self.assertFalse((path/'muxed').exists())

    def test_synthetic_session_never_opens_a_controller_even_with_host(self):
        with tempfile.TemporaryDirectory() as root:
            session = Session(root=root, config=CaptureConfig(synthetic=True), controller_host="127.0.0.1")
            self.assertIsNone(session.controller_host)

    def test_truncated_media_is_rejected_instead_of_returned_as_frame(self):
        with self.assertRaises(EOFError):
            read_exact(io.BytesIO(b"abc"), 4)
        self.assertIsNone(read_exact(io.BytesIO(), 4))

    def test_closed_or_stalled_capture_never_returns_cached_observation(self):
        capture = Capture("unused")
        capture._frame = Frame(0, 0, time.monotonic_ns() - 1_000_000_000, 1, 1, b"abc")
        with self.assertRaises(TimeoutError):
            capture.frame(timeout=.01)
        capture._video_eof = True
        capture._frame = Frame(1, 1, time.monotonic_ns(), 1, 1, b"abc")
        with self.assertRaises(RuntimeError):
            capture.frame(timeout=.01)

    def test_recording_accepts_delayed_frames_while_monitoring_still_requires_fresh_video(self):
        capture = Capture("unused")
        now = 10_000_000_000
        delayed = Frame(1, 1.0, now - 1_500_000, 1, 1, b"abc", now - 667_000_000)
        capture._frame = delayed
        with patch("mac.capture.time.monotonic_ns", return_value=now):
            with self.assertRaises(TimeoutError):
                capture.frame(timeout=0)
            self.assertIs(capture.recording_frame(timeout=0), delayed)
            with self.assertRaises(TimeoutError):
                capture.recording_frame(after_index=1, timeout=0)
        with patch("mac.capture.time.monotonic_ns", return_value=now + 2_000_000_000):
            with self.assertRaises(TimeoutError):
                capture.recording_frame(timeout=0)
        capture._video_eof = True
        with self.assertRaises(RuntimeError):
            capture.recording_frame(timeout=0)

    def test_hardware_sessions_are_exclusive_and_release_lock_on_failure(self):
        class FakeCapture:
            frames_received = audio_blocks_received = 0
            audio_quality = video_quality = None
            def __init__(self, *args):
                pass
            def start(self):
                pass
            def close(self):
                pass

        with tempfile.TemporaryDirectory() as root:
            lock = Path(root) / "hardware.lock"
            with (patch("mac.session.hardware_lock_path", return_value=lock),
                  patch("mac.session.Capture", FakeCapture), patch("mac.storage.RUNS", Path(root))):
                with Session(root=root):
                    with self.assertRaises(RuntimeError):
                        with Session(root=root):
                            self.fail("two hardware sessions acquired one lock")
                # The failed second acquisition must not keep the first locked.
                with Session(root=root):
                    pass


class SyntheticCaptureTests(unittest.TestCase):
    def test_capture_preserves_fractional_source_ticks_across_segments(self):
        from mac.verify_recording import verify
        # Resolve fallback binaries before intercepting only capture launches.
        # imageio's discovery can itself invoke Popen with `-version`.
        executable=find_ffmpeg()
        original_popen=subprocess.Popen
        def fractional_source(command, *args, **kwargs):
            command=list(command)
            source=next(i for i,value in enumerate(command) if value.startswith('testsrc2='))
            # Source cadence differs from its nominal rate. A default 1/60
            # encoder timebase rounds distinct timestamps onto duplicate DTS.
            command[source]+=',settb=1/60000,setpts=N*900'
            return original_popen(command,*args,**kwargs)
        config=CaptureConfig(synthetic=True,audio_device=None,encoder='libx264',
            width=160,height=90,fps=60,observation_width=160,observation_height=90,
            segment_seconds=1)
        with tempfile.TemporaryDirectory() as root:
            with patch('mac.capture.find_ffmpeg',return_value=executable), \
                    patch('mac.capture.subprocess.Popen',side_effect=fractional_source):
                with Session(root=root,config=config) as session:
                    frame=session.observe()
                    end=time.monotonic()+2.2
                    while time.monotonic()<end:
                        frame=session.observe(after_index=frame.index)
            result=verify(session.directory)
            self.assertEqual(result['status'],'verified')
            self.assertEqual(result['decoded_video_frames'],result['counts']['frames'])
            self.assertGreaterEqual(len(result['video']),2)
            self.assertEqual(result['video_quality']['timestamp_warnings'],0)

    def test_recording_and_latest_observations_share_source_pts(self):
        try:
            binary = find_ffmpeg()
        except RuntimeError:
            self.skipTest("FFmpeg is not installed")
        probe = shutil.which("ffprobe")
        if not probe:
            for candidate in ("/opt/homebrew/bin/ffprobe", "/usr/local/bin/ffprobe"):
                if Path(candidate).is_file():
                    probe = candidate
                    break
        if not probe:
            self.skipTest("ffprobe is not installed")
        cfg = CaptureConfig(width=320, height=180, fps=20,
                            observation_width=160, observation_height=90,
                            synthetic=True, encoder="libx264")
        with tempfile.TemporaryDirectory() as root:
            with Session(root=root, config=cfg) as session:
                first = session.observe()
                audio = session.audio()
                self.assertEqual(len(first.rgb), 160 * 90 * 3)
                self.assertEqual(len(audio.pcm_s16le), audio.samples * 2 * 2)
                self.assertTrue(any(audio.pcm_s16le))
                # Let the consumer lag: it must get the latest frame, not a queue.
                time.sleep(0.4)
                latest = session.observe(after_index=first.index)
                self.assertGreater(latest.index, first.index + 1)
                self.assertGreater(latest.source_pts_s, first.source_pts_s)
                self.assertGreater(latest.received_monotonic_ns, first.received_monotonic_ns)
                latest.save_png(session.directory / "snapshot.png")
            metadata = json.loads((session.directory / "session.json").read_text())
            self.assertEqual(metadata["status"], "completed")
            self.assertEqual(metadata["source"], "synthetic")
            details = json.loads(subprocess.check_output([
                str(probe), "-v", "error", "-count_frames", "-show_streams", "-of", "json",
                str(session.directory / "media.mp4"),
            ]))
            video = next(s for s in details["streams"] if s["codec_type"] == "video")
            sound = next(s for s in details["streams"] if s["codec_type"] == "audio")
            self.assertEqual(int(video["nb_read_frames"]), metadata["frames"])
            self.assertEqual(int(sound["sample_rate"]), 48000)
            events = [json.loads(line) for line in (session.directory / "events.jsonl").read_text().splitlines()]
            frames = [e for e in events if e["event"] == "frame"]
            self.assertEqual(len(frames), metadata["frames"])
            self.assertEqual([e["frame_id"] for e in frames], list(range(len(frames))))
            self.assertAlmostEqual(frames[-1]["source_pts_s"], (len(frames) - 1) / 20, places=3)
            self.assertTrue(any(e["event"] == "audio" for e in events))


if __name__ == "__main__":
    unittest.main()

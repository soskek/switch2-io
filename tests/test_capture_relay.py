"""Opt-in recording transport lifecycle: real synthetic FFmpeg, never hardware."""
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from mac.capture import Capture, CaptureConfig, Frame, find_ffmpeg, _finish_recording_processes
from mac.event_log import EventLog
from mac.session import Session
from mac.verify_recording import verify


class CaptureRelayTests(unittest.TestCase):
    def config(self, **values):
        return CaptureConfig(synthetic=True, audio_device=None, encoder='libx264',
            width=160, height=90, fps=20, observation_width=160,
            observation_height=90, segment_seconds=1, recording_relay=True, **values)

    def test_opt_in_is_boolean_segmented_only_default_has_no_relay_status(self):
        self.assertFalse(CaptureConfig().recording_relay)
        with self.assertRaisesRegex(ValueError, 'segmented'):
            CaptureConfig(recording_relay=True)
        for value in (1, 'true', None):
            with self.assertRaisesRegex(ValueError, 'boolean'):
                CaptureConfig(segment_seconds=1, recording_relay=value)
        self.assertNotIn('recording_relay', Capture('unused').quality_snapshot()['video'])

    def test_default_launch_still_has_one_output_process_and_direct_segment_sink(self):
        commands=[]
        binary=find_ffmpeg(); original=subprocess.Popen
        def launch(command, *args, **kwargs):
            commands.append(command)
            return original(command,*args,**kwargs)
        with tempfile.TemporaryDirectory() as root:
            cfg=CaptureConfig(synthetic=True,audio_device=None,encoder='libx264',
                width=160,height=90,fps=20,observation_width=160,observation_height=90,segment_seconds=1)
            with patch('mac.capture.find_ffmpeg',return_value=binary), patch('mac.capture.subprocess.Popen',side_effect=launch):
                with Session(root=root,config=cfg) as session:
                    session.observe()
        self.assertEqual(len(commands),1)
        self.assertIn('segment',commands[0])
        self.assertNotIn('-xerror',commands[0])
        self.assertIsNone(session.capture._recording_muxer)
        self.assertFalse((session.directory/'recording-muxer.log').exists())

    def test_synthetic_opt_in_all_segment_frames_and_timestamp_ticks_verify(self):
        with tempfile.TemporaryDirectory() as root:
            with Session(root=root,config=self.config()) as session:
                frame=session.observe()
                end=time.monotonic()+2.2
                while time.monotonic()<end:
                    frame=session.observe(after_index=frame.index)
                state=session.capture.quality_snapshot()['video']['recording_relay']
                self.assertIsNone(state['error'])
                self.assertIsNone(state['muxer_returncode'])
            report=verify(session.directory)
            self.assertEqual(report['status'],'verified')
            self.assertEqual(report['decoded_video_frames'],report['counts']['frames'])
            self.assertGreaterEqual(len(report['video']),2)
            relay=report['video_quality']['recording_relay']
            self.assertTrue(relay['relay']['completed'])
            self.assertEqual(relay['relay']['pending_bytes'],0)
            self.assertEqual(relay['relay']['read_sha256'],relay['relay']['written_sha256'])
            self.assertEqual(relay['muxer_returncode'],0)
            self.assertFalse(relay['relay']['worker_alive'])
            self.assertEqual(relay['muxer_log']['pending_records'],0)

    def test_source_launch_failure_reaps_started_sink_and_keeps_failed_index(self):
        binary=find_ffmpeg(); original=subprocess.Popen
        children=[]
        def launch(command,*args,**kwargs):
            if any(str(value).startswith('testsrc2=') for value in command):
                raise OSError('injected source spawn failure')
            child=original(command,*args,**kwargs); children.append(child); return child
        with tempfile.TemporaryDirectory() as root:
            events=EventLog(Path(root)/'events.jsonl',async_write=True)
            capture=Capture(root,self.config(),events)
            try:
                with patch('mac.capture.find_ffmpeg',return_value=binary), patch('mac.capture.subprocess.Popen',side_effect=launch):
                    with self.assertRaisesRegex(OSError,'source spawn failure'):
                        capture.start()
            finally: events.close()
            index=json.loads((Path(root)/'recording.json').read_text())
            self.assertEqual(index['quality_status'],'failed')
            self.assertIn('source spawn failure',index['video_quality']['recording_relay']['error'])
            self.assertEqual(len(children),1)
            self.assertIsNotNone(children[0].poll())
            self.assertFalse(capture._recording_relay.diagnostics()['worker_alive'])
            self.assertTrue(all(not t.is_alive() for t in capture._threads))

    def test_sink_launch_failure_closes_pipes_and_keeps_failed_index(self):
        with tempfile.TemporaryDirectory() as root:
            events=EventLog(Path(root)/'events.jsonl',async_write=True)
            capture=Capture(root,self.config(),events)
            opened=[]; original=os.pipe
            def pipe():
                pair=original();opened.extend(pair);return pair
            try:
                with patch('mac.capture.find_ffmpeg',return_value=find_ffmpeg()), \
                        patch('mac.capture.os.pipe',side_effect=pipe), \
                        patch('mac.capture.subprocess.Popen',side_effect=OSError('injected sink spawn failure')):
                    with self.assertRaisesRegex(OSError,'sink spawn failure'):
                        capture.start()
            finally: events.close()
            for fd in opened:
                with self.assertRaises(OSError):os.fstat(fd)
            self.assertEqual(json.loads((Path(root)/'recording.json').read_text())['quality_status'],'failed')

    def test_muxer_exit_refuses_cached_frame_and_close_keeps_failed_index(self):
        with tempfile.TemporaryDirectory() as root:
            events=EventLog(Path(root)/'events.jsonl',async_write=True)
            capture=Capture(root,self.config(),events).start()
            try:
                capture.frame()
                capture._recording_muxer.kill();capture._recording_muxer.wait(timeout=2)
                with self.assertRaisesRegex(RuntimeError,'exited|BrokenPipe|pipe'):
                    capture.frame()
                with self.assertRaises(RuntimeError):capture.close()
            finally:events.close()
            index=json.loads((Path(root)/'recording.json').read_text())
            self.assertEqual(index['quality_status'],'failed')
            self.assertIsNotNone(capture._process.poll())
            self.assertFalse(capture._recording_relay.diagnostics()['completed'])

    def test_three_second_disk_stall_keeps_rgb_fresh_and_drains_all_frames(self):
        # Suspend only this test's synthetic segment writer, never the input FFmpeg.
        cfg = CaptureConfig(synthetic=True, audio_device=None, encoder="libx264",
                            width=640, height=360, fps=30, observation_width=160,
                            observation_height=90, segment_seconds=2, fragmented=True,
                            video_bitrate_kbps=1800, recording_relay=True)
        with tempfile.TemporaryDirectory() as root:
            with Session(root=root, config=cfg) as session:
                first = session.observe_recording()
                sink = session.capture._recording_muxer
                sink.send_signal(signal.SIGSTOP)
                try:
                    until = time.monotonic() + 3.5
                    frame = first
                    while time.monotonic() < until:
                        frame = session.observe_recording(after_index=frame.index, timeout=1)
                    self.assertGreater(frame.index - first.index, 60)
                    self.assertGreater(session.capture._recording_relay.diagnostics()["pending_bytes"], 0)
                finally:
                    sink.send_signal(signal.SIGCONT)
                session.observe_recording(after_index=frame.index)
            report = verify(session.directory)
            self.assertEqual(report["status"], "verified")
            self.assertEqual(report["decoded_video_frames"], report["counts"]["frames"])
            relay = report["video_quality"]["recording_relay"]["relay"]
            self.assertTrue(relay["completed"])
            self.assertEqual(relay["read_sha256"], relay["written_sha256"])
            self.assertEqual(relay["pending_bytes"], 0)

    def test_clean_video_cannot_clear_an_incomplete_journal_tail(self):
        with tempfile.TemporaryDirectory() as root:
            with Session(root=root, config=self.config()) as session:
                session.observe_recording()
                session.capture.close()
                session.events("human_station_input_tail", status="ordinal_gap", copied=2)
            with self.assertRaisesRegex(ValueError, "independent input tail incomplete"):
                verify(session.directory)
            result = verify(session.directory, inspect_failed=True)
            self.assertEqual(result["media_payload_status"], "verified")
            self.assertEqual(result["status"], "failed")
            self.assertIn("ordinal_gap", result["quality_issues"][0])

    def test_stalled_muxer_on_close_is_killed_and_failed_even_after_pipe_drained(self):
        with tempfile.TemporaryDirectory() as root:
            events=EventLog(Path(root)/'events.jsonl',async_write=True)
            capture=Capture(root,self.config(),events).start()
            try:
                capture.frame()
                capture._recording_muxer.send_signal(signal.SIGSTOP)
                def bounded(*args,**kwargs):return _finish_recording_processes(*args,timeout=.2)
                with patch('mac.capture._finish_recording_processes',side_effect=bounded):
                    with self.assertRaises(RuntimeError):capture.close()
            finally:events.close()
            self.assertIsNotNone(capture._recording_muxer.poll())
            self.assertIsNotNone(capture._process.poll())
            self.assertEqual(json.loads((Path(root)/'recording.json').read_text())['quality_status'],'failed')

    def test_failed_shutdown_events_still_keep_relay_stats_and_failed_index(self):
        with tempfile.TemporaryDirectory() as root:
            logger=EventLog(Path(root)/'events.jsonl',async_write=True)
            def events(name,**fields):
                if name=='capture_stopped':raise OSError('injected JSON shutdown failure')
                logger(name,**fields)
            capture=Capture(root,self.config(),events).start()
            try:
                capture.frame()
                with self.assertRaisesRegex(OSError,'JSON shutdown failure'):capture.close()
            finally:logger.close()
            index=json.loads((Path(root)/'recording.json').read_text())
            self.assertEqual(index['quality_status'],'failed')
            self.assertIn('JSON shutdown failure',index['event_log_error'])
            self.assertEqual(index['video_quality']['recording_relay']['muxer_returncode'],0)
            self.assertEqual(index['video_quality']['recording_relay']['relay']['pending_bytes'],0)

    def test_sink_timestamp_warning_is_failure_even_during_close(self):
        with tempfile.TemporaryDirectory() as root:
            capture=Capture(root,self.config())
            from types import SimpleNamespace
            capture._recording_muxer=SimpleNamespace(stderr=io.BytesIO(b'Non-monotonic DTS\n'))
            capture._recording_log=io.StringIO()
            capture._closing=True
            capture._guard(capture._read_recording_stderr,())
            self.assertIsInstance(capture._error,RuntimeError)
            self.assertEqual(capture.video_quality['timestamp_warnings'],1)

    def test_fractional_source_ticks_remain_unrounded_across_relay_segments(self):
        original=subprocess.Popen; binary=find_ffmpeg()
        def launch(command,*args,**kwargs):
            command=list(command)
            for i,value in enumerate(command):
                if str(value).startswith('testsrc2='):
                    command[i]+=',settb=1/60000,setpts=N*2700'
            return original(command,*args,**kwargs)
        with tempfile.TemporaryDirectory() as root:
            with patch('mac.capture.find_ffmpeg',return_value=binary), patch('mac.capture.subprocess.Popen',side_effect=launch):
                with Session(root=root,config=self.config()) as session:
                    frame=session.observe();end=time.monotonic()+2.2
                    while time.monotonic()<end:frame=session.observe(after_index=frame.index)
            report=verify(session.directory)
            self.assertEqual(report['status'],'verified')
            self.assertEqual(report['decoded_video_frames'],report['counts']['frames'])
            self.assertEqual(report['video_quality']['timestamp_warnings'],0)

    def test_synthetic_audio_and_video_remain_in_segmented_remux(self):
        config=CaptureConfig(synthetic=True,encoder='libx264',width=160,height=90,
            fps=20,observation_width=160,observation_height=90,segment_seconds=1,recording_relay=True)
        with tempfile.TemporaryDirectory() as root:
            with Session(root=root,config=config) as session:
                frame=session.observe(); block=session.audio();end=time.monotonic()+1.3
                self.assertTrue(any(block.pcm_s16le))
                while time.monotonic()<end:frame=session.observe(after_index=frame.index)
            report=verify(session.directory)
            self.assertEqual(report['status'],'verified')
            self.assertEqual(report['decoded_video_frames'],report['counts']['frames'])
            self.assertGreater(report['counts']['audio_samples'],0)
            rows = [json.loads(line) for line in (session.directory/'events.jsonl').read_text().splitlines()]
            command = next(event['command'] for event in rows if event['event'] == 'capture_started')
            self.assertEqual(command.count('-i'), 1)
            generator = command[command.index('-i') + 1]
            self.assertIn('[out0];sine=', generator)
            self.assertTrue(generator.endswith('[out1]'))

    def test_failed_started_event_drains_children_and_writes_failed_index(self):
        for failed_event in ('recording_relay_started','capture_started'):
            with self.subTest(event=failed_event), tempfile.TemporaryDirectory() as root:
                log=EventLog(Path(root)/'events.jsonl',async_write=True)
                def events(name,**fields):
                    if name==failed_event:raise OSError('injected started event failure')
                    log(name,**fields)
                cap=Capture(root,self.config(),events)
                try:
                    with self.assertRaisesRegex(OSError,'started event failure'):cap.start()
                finally:log.close()
                if cap._process is not None:self.assertIsNotNone(cap._process.poll())
                self.assertIsNotNone(cap._recording_muxer.poll())
                index=json.loads((Path(root)/'recording.json').read_text())
                self.assertEqual(index['quality_status'],'failed')
                # A fully drained pipe can coexist with a failed event/index;
                # completed here is pipe bytes only, not recording success.
                self.assertFalse(cap._recording_relay.diagnostics()['worker_alive'])
                if failed_event=='capture_started':
                    self.assertEqual(cap._recording_relay.diagnostics()['pending_bytes'],0)

    def test_failed_pipe_stream_close_still_closes_all_children_and_index(self):
        with tempfile.TemporaryDirectory() as root:
            log=EventLog(Path(root)/'events.jsonl',async_write=True)
            cap=Capture(root,self.config(),log).start();cap.frame()
            stream=cap._process.stdin
            class BadClose:
                def write(self,value):return stream.write(value)
                def flush(self):return stream.flush()
                def close(self):
                    stream.close();raise OSError('injected source pipe close failure')
            cap._process.stdin=BadClose()
            try:
                with self.assertRaises(RuntimeError):cap.close()
            finally:log.close()
            self.assertIsNotNone(cap._process.poll())
            self.assertIsNotNone(cap._recording_muxer.poll())
            self.assertTrue(cap._process.stdout.closed)
            self.assertEqual(json.loads((Path(root)/'recording.json').read_text())['quality_status'],'failed')

"""A real child process keeps recording while the parent's Python GIL is held."""

import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import wave

from mac.audio_process import NativeAudioProcess


FIXTURE = '''
import sys, threading, time
from types import SimpleNamespace
class Stream:
    latency=.05
    def __init__(self, **kwargs):
        self.callback=kwargs['callback']; self.stop_event=threading.Event()
    def start(self):
        self.thread=threading.Thread(target=self.run); self.thread.start()
    def run(self):
        index=0; origin=time.monotonic()
        while not self.stop_event.is_set():
            adc=origin+index*.01
            self.callback(b'\\x01\\0\\x02\\0'*480,480,
                SimpleNamespace(inputBufferAdcTime=adc,currentTime=time.monotonic()),'')
            index+=1
            self.stop_event.wait(max(0,origin+index*.01-time.monotonic()))
    def stop(self): self.stop_event.set(); self.thread.join(1)
    def close(self): pass
sys.modules['sounddevice']=SimpleNamespace(
    query_devices=lambda:[dict(name='capture',max_input_channels=2)],RawInputStream=Stream)
from mac.audio_worker import main
raise SystemExit(main())
'''


class AudioProcessTests(unittest.TestCase):
    def make_audio(self, root, device="capture", fixture=FIXTURE):
        blocks=[]
        events=[]
        audio=NativeAudioProcess(Path(root)/"audio.wav",device,blocks.append,
            lambda event,**fields:events.append((event,fields)),
            _command=[sys.executable,"-c",fixture])
        return audio,blocks,events

    def test_stop_request_ends_real_producer_before_close_waits_or_reaps(self):
        with tempfile.TemporaryDirectory() as root:
            audio,blocks,_=self.make_audio(root)
            audio.start()
            deadline=time.monotonic()+2
            while len(blocks)<4 and time.monotonic()<deadline:time.sleep(.005)
            audio.request_stop();audio.request_stop()
            # A different backend can wait now without recording more PCM.
            self.assertTrue(audio._done.wait(2))
            audio._process.wait(timeout=2)
            final=len(blocks);time.sleep(.08);self.assertEqual(len(blocks),final)
            audio.close()
            with wave.open(str(Path(root)/'audio.wav'))as wav:
                self.assertEqual(wav.getnframes(),audio.samples)
            self.assertEqual(audio.samples,sum(b.samples for b in blocks))

    def test_stop_request_is_nonwaiting_but_close_drains_inflight_wav(self):
        injection='''
import wave
original=wave.Wave_write.writeframesraw
count=0
def delayed(self,data):
    global count
    count+=1
    if count==4:time.sleep(.4)
    return original(self,data)
wave.Wave_write.writeframesraw=delayed
'''
        fixture=FIXTURE.replace('from mac.audio_worker import main',injection+'\nfrom mac.audio_worker import main')
        with tempfile.TemporaryDirectory()as root:
            audio,blocks,_=self.make_audio(root,fixture=fixture);audio.start()
            deadline=time.monotonic()+2
            while len(blocks)<8 and time.monotonic()<deadline:time.sleep(.005)
            began=time.monotonic();audio.request_stop()
            self.assertLess(time.monotonic()-began,.1)
            audio.close()
            self.assertEqual(audio.pending_write_blocks,0)
            with wave.open(str(Path(root)/'audio.wav'))as wav:
                self.assertEqual(wav.getnframes(),sum(b.samples for b in blocks))

    def test_blocked_parent_publisher_is_diagnosed_without_relaxing_timeout(self):
        entered, release = threading.Event(), threading.Event()
        with tempfile.TemporaryDirectory() as root:
            audio, blocks, _ = self.make_audio(root)
            def publish(block):
                if block.index == 3:
                    entered.set()
                    release.wait(2)
                blocks.append(block)
            audio.publish = publish
            audio.start()
            try:
                self.assertTrue(entered.wait(2))
                time.sleep(.55)
                with self.assertRaisesRegex(RuntimeError, 'publishing_audio_block'):
                    audio.check()
            finally:
                release.set()
                audio.close()
            timing = audio.timing_diagnostics()
            self.assertGreaterEqual(timing['max_publish_duration_ns'], 500_000_000)
            self.assertEqual(timing['slowest_publish_block'], 3)
            self.assertEqual(sum(b.samples for b in blocks), audio.samples)

    def test_blocked_worker_wav_write_keeps_pcm_live_and_close_drains_disk_queue(self):
        injection = '''
import wave
original_write = wave.Wave_write.writeframesraw
writes = 0
def slow_write(self, data):
    global writes
    writes += 1
    if writes == 10:
        time.sleep(.8)
    return original_write(self, data)
wave.Wave_write.writeframesraw = slow_write
'''
        fixture = FIXTURE.replace('from mac.audio_worker import main',
                                  injection+'\nfrom mac.audio_worker import main')
        with tempfile.TemporaryDirectory() as root:
            audio, blocks, _ = self.make_audio(root, fixture=fixture)
            audio.start()
            try:
                deadline = time.monotonic()+2
                while len(blocks) < 60 and time.monotonic() < deadline:
                    audio.check()  # Still uses the original 500 ms PCM update guard.
                    time.sleep(.005)
                self.assertGreaterEqual(len(blocks), 60)
                self.assertEqual(audio.samples, 9*480)
                self.assertGreater(audio.pending_write_blocks, 0)
                audio.check()
            finally:
                audio.close()
            timing = audio.timing_diagnostics()
            self.assertGreaterEqual(timing['max_write_duration_ns'], 500_000_000)
            self.assertEqual(timing['slowest_write_block'], 9)
            self.assertLess(timing['max_publish_duration_ns'], 500_000_000)
            self.assertEqual(sum(b.samples for b in blocks), audio.samples)
            self.assertEqual(audio.pending_write_blocks, 0)

    def test_disk_queue_overflow_is_failed_even_while_pcm_input_continues(self):
        injection = '''
import queue, wave
from mac.audio import NativeAudio
original_init = NativeAudio.__init__
def bounded_init(self, *args, **kwargs):
    original_init(self, *args, **kwargs)
    self._disk_queue = queue.Queue(maxsize=2)
NativeAudio.__init__ = bounded_init
original_write = wave.Wave_write.writeframesraw
def slow_write(self, data):
    time.sleep(.2)
    return original_write(self, data)
wave.Wave_write.writeframesraw = slow_write
'''
        fixture = FIXTURE.replace('from mac.audio_worker import main',
                                  injection+'\nfrom mac.audio_worker import main')
        with tempfile.TemporaryDirectory() as root:
            audio, _, _ = self.make_audio(root, fixture=fixture)
            audio.start()
            self.assertTrue(audio._done.wait(2))
            with self.assertRaisesRegex(RuntimeError, 'PCM disk queue is full'):
                audio.check()
            with self.assertRaisesRegex(RuntimeError, 'PCM disk queue is full'):
                audio.close()
            with wave.open(str(Path(root)/'audio.wav')) as stream:
                self.assertEqual(stream.getnframes(), audio.samples)

    def test_disk_write_failure_is_preserved_with_partial_wav(self):
        injection = '''
import wave
original_write = wave.Wave_write.writeframesraw
writes = 0
def fail_write(self, data):
    global writes
    writes += 1
    if writes == 10:
        raise OSError('injected disk failure')
    return original_write(self, data)
wave.Wave_write.writeframesraw = fail_write
'''
        fixture = FIXTURE.replace('from mac.audio_worker import main',
                                  injection+'\nfrom mac.audio_worker import main')
        with tempfile.TemporaryDirectory() as root:
            audio, _, _ = self.make_audio(root, fixture=fixture)
            audio.start()
            time.sleep(.2)
            with self.assertRaisesRegex(RuntimeError, 'injected disk failure'):
                audio.close()
            self.assertEqual(audio.samples, 9*480)
            with wave.open(str(Path(root)/'audio.wav')) as stream:
                self.assertEqual(stream.getnframes(), audio.samples)

    def test_completed_segment_sync_does_not_stall_pcm_and_close_drains_all_samples(self):
        injection = '''
import os
original_fsync = os.fsync
syncs = 0
def slow_fsync(fd):
    global syncs
    syncs += 1
    if syncs == 1:
        time.sleep(.7)
    return original_fsync(fd)
os.fsync = slow_fsync
'''
        fixture = FIXTURE.replace('from mac.audio_worker import main',
                                  injection+'\nfrom mac.audio_worker import main')
        with tempfile.TemporaryDirectory() as root:
            audio, blocks, _ = self.make_audio(root, fixture=fixture)
            audio.segment_seconds = 1
            audio.start()
            deadline = time.monotonic()+3
            try:
                while audio.samples < 48000*1.5 and time.monotonic() < deadline:
                    audio.check()  # The existing 500 ms liveness guard remains active.
                    time.sleep(.02)
                self.assertGreaterEqual(audio.samples, 48000*1.5)
            finally:
                audio.close()
            self.assertGreaterEqual(audio.max_finalize_duration_ns, 500_000_000)
            self.assertEqual(audio.slowest_finalize_segment, 0)
            self.assertLess(audio.max_write_duration_ns, 500_000_000)
            self.assertEqual(sum(b.samples for b in blocks), audio.samples)
            total = 0
            for path in sorted(Path(root).glob('audio-*.wav')):
                with wave.open(str(path)) as stream:
                    total += stream.getnframes()
            self.assertEqual(total, audio.samples)

    def test_child_records_through_parent_gil_stall_and_closes_all_samples(self):
        with tempfile.TemporaryDirectory() as root:
            audio,blocks,events=self.make_audio(root)
            audio.start()
            previous=sys.getswitchinterval()
            try:
                sys.setswitchinterval(.5)
                deadline=time.monotonic()+.3
                while time.monotonic()<deadline:
                    pass
            finally:
                sys.setswitchinterval(previous)
                audio.close()
            self.assertEqual(audio.gaps,0)
            self.assertEqual(audio.status_errors,0)
            self.assertGreaterEqual(audio.samples,480*25)
            self.assertEqual(sum(b.samples for b in blocks),audio.samples)
            self.assertTrue(any(event=='native_audio_worker_started' for event,_ in events))
            self.assertIsNotNone(audio._process.poll())
            with wave.open(str(Path(root)/"audio.wav")) as stream:
                self.assertEqual(stream.getnframes(),audio.samples)

    def test_worker_startup_failure_and_termination_are_visible_and_bounded(self):
        with tempfile.TemporaryDirectory() as root:
            audio,_,_=self.make_audio(root,device="missing capture")
            with self.assertRaisesRegex(RuntimeError,"一意"):
                audio.start()
            self.assertIsNotNone(audio._process.poll())
        with tempfile.TemporaryDirectory() as root:
            audio,_,_=self.make_audio(root)
            audio.start()
            audio._process.kill()
            audio._done.wait(2)
            with self.assertRaises(RuntimeError): audio.check()
            with self.assertRaises(RuntimeError): audio.close()
            self.assertIsNotNone(audio._process.poll())

    def test_worker_quality_failure_preserves_pcm_and_reaches_parent(self):
        fixture=FIXTURE.replace('adc=origin+index*.01',
                                'adc=origin+index*.01+(.01 if index>=2 else 0)')
        with tempfile.TemporaryDirectory() as root:
            audio,_,_=self.make_audio(root,fixture=fixture)
            audio.start()
            time.sleep(.1)
            with self.assertRaisesRegex(RuntimeError,'gaps=1'):
                audio.close()
            self.assertEqual(audio.gaps,1)
            with wave.open(str(Path(root)/"audio.wav")) as stream:
                self.assertEqual(stream.getnframes(),audio.samples)
                self.assertGreater(audio.samples,0)

    def test_parent_sigkill_closes_worker_via_stdin_eof(self):
        with tempfile.TemporaryDirectory() as root:
            script=("from pathlib import Path; import json,sys,time; "
                    "from mac.audio_process import NativeAudioProcess; "
                    f"a=NativeAudioProcess(Path(sys.argv[1])/'audio.wav','capture',lambda b:None,lambda *a,**k:None,_command=[sys.executable,'-c',{FIXTURE!r}]).start(); "
                    "print(json.dumps({'pid':a._process.pid}),flush=True); time.sleep(60)")
            parent=subprocess.Popen([sys.executable,'-c',script,root],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            worker=None
            stopped=False
            try:
                self.assertTrue(select.select([parent.stdout],[],[],5)[0])
                worker=json.loads(parent.stdout.readline())["pid"]
                time.sleep(.1)
                parent.kill(); parent.wait(timeout=2)
                deadline=time.monotonic()+3
                while time.monotonic()<deadline:
                    result=subprocess.run(['ps','-o','stat=','-p',str(worker)],capture_output=True,text=True)
                    if result.returncode or not result.stdout.strip() or result.stdout.strip().startswith('Z'):
                        stopped=True; break
                    time.sleep(.02)
                self.assertTrue(stopped,"audio worker survived parent loss")
                with wave.open(str(Path(root)/'audio.wav')) as stream:
                    self.assertGreater(stream.getnframes(),0)
                    self.assertEqual(len(stream.readframes(stream.getnframes())),stream.getnframes()*4)
            finally:
                if parent.poll() is None:
                    parent.kill(); parent.wait(timeout=2)
                parent.stdout.close(); parent.stderr.close()
                if worker is not None and not stopped:
                    try: os.kill(worker,signal.SIGKILL)
                    except ProcessLookupError: pass


if __name__ == '__main__':
    unittest.main()

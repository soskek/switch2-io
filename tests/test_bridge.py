"""Local IPC, fresh-frame input leases, and recording across worker deaths."""

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch
import unittest

from mac.bridge import BridgeState
from mac.bridge_client import BridgeClient
from mac.capture import Frame
from mac.capture import find_ffmpeg
from mac.capture import CaptureConfig
from mac.signal_health import reference


class LeaseTests(unittest.TestCase):
    def test_known_capture_error_releases_lease_and_blocks_new_input(self):
        state, sent, events = self.make()
        state.session.config = CaptureConfig()
        observed = dict(index=1,captured=time.monotonic_ns())
        state.command("client",{"op":"acquire"},observed)
        state.command("client",{"op":"send","frame_id":1,"state":{"lx":255}},observed)
        metadata,rgb=reference()
        state.inspect_frame(Frame(2,0,time.monotonic_ns(),metadata["width"],metadata["height"],rgb))
        self.assertIsNone(state.owner)
        self.assertEqual(sent,[{"lx":255},{},{},{}])
        with self.assertRaisesRegex(RuntimeError,"No Signal"):
            state.command("client",{"op":"acquire"},observed)
        self.assertEqual(events[-1][1]["reason"],"capture_no_signal")
        # A black interval after the device error cannot reopen input. Visible
        # content must persist for .5 s; this still does not identify a game.
        blank=Frame(3,0,time.monotonic_ns(),metadata["width"],metadata["height"],bytes(len(rgb)))
        state.inspect_frame(blank)
        self.assertTrue(state.signal_blocked)
        visible=bytes([100])*len(rgb)
        with patch('mac.bridge.time.monotonic',return_value=10):
            state.inspect_frame(Frame(4,0,time.monotonic_ns(),640,360,visible))
        self.assertTrue(state.signal_blocked)
        with patch('mac.bridge.time.monotonic',return_value=10.6):
            state.inspect_frame(Frame(5,0,time.monotonic_ns(),640,360,visible))
        self.assertFalse(state.signal_blocked)

    def test_release_retries_survive_a_busy_single_packet_receiver(self):
        class BusyPad:
            command_id=0
            state={}
            ready=0
            def send(self, **state):
                self.command_id+=1
                now=time.monotonic()
                if now >= self.ready:
                    self.state=state
                    self.ready=now+.015
        pad=BusyPad()
        session=SimpleNamespace(pad=pad,events=lambda *args,**fields:None)
        bridge=BridgeState(session)
        observed=dict(index=1,captured=time.monotonic_ns())
        bridge.command("client",{"op":"acquire"},observed)
        bridge.command("client",{"op":"send","frame_id":1,"state":{"lx":255}},observed)
        self.assertEqual(pad.state,{"lx":255})
        bridge.command("client",{"op":"neutral"},observed)
        self.assertEqual(pad.state,{})
        self.assertIsNone(bridge.owner)

    def make(self, **options):
        class Pad:
            command_id = 0
            def send(self, **state):
                self.command_id += 1
                sent.append(state)
        sent, events = [], []
        session = SimpleNamespace(pad=Pad(), events=lambda event, **fields: events.append((event, fields)))
        return BridgeState(session, lease_seconds=.1, **options), sent, events

    def test_expiry_releases_without_repeating_action_and_allows_new_owner(self):
        state, sent, events = self.make()
        frame = dict(index=5, captured=time.monotonic_ns())
        state.command("first", {"op":"acquire"}, frame)
        state.command("first", {"op":"send", "frame_id":5, "state":{"lx":255}}, frame)
        with self.assertRaisesRegex(RuntimeError, "another client"):
            state.command("second", {"op":"acquire"}, frame)
        state.expires = time.monotonic()-1
        state.expire()
        self.assertEqual(sent, [{"lx":255}, {}, {}, {}])
        self.assertIsNone(state.owner)
        state.command("second", {"op":"acquire"}, frame)
        state.disconnected("second")
        self.assertIsNone(state.owner)
        self.assertEqual([fields["reason"] for event, fields in events if event=="controller_lease_released"],
                         ["input_deadline", "client_disconnected"])

    def test_unobserved_or_stale_input_is_rejected_and_lease_is_released(self):
        state, sent, _ = self.make()
        for observation in ({}, {"index":3, "captured":time.monotonic_ns()-600_000_000}):
            state.command("first", {"op":"acquire"}, observation)
            with self.assertRaisesRegex(RuntimeError, "fresh observation"):
                state.command("first", {"op":"send", "frame_id":3, "state":{"lx":255}}, observation)
        self.assertTrue(all(report=={} for report in sent))

    def test_tighter_observation_limit_rejects_a_report_after_worker_delay(self):
        state, sent, events = self.make(observation_max_age_seconds=.115)
        frame = dict(index=5, captured=900_000_000)
        action = {"op": "send", "frame_id": 5, "state": {"buttons": ["A"]}}
        state.command("worker", {"op": "acquire"}, frame)
        with patch("mac.bridge.time.monotonic_ns", return_value=1_000_000_000):
            state.command("worker", action, frame)
        with patch("mac.bridge.time.monotonic_ns", return_value=1_016_000_000):
            with self.assertRaisesRegex(RuntimeError, "fresh observation"):
                state.command("worker", action, frame)
        self.assertEqual(sent, [{"buttons": ["A"]}, {}, {}, {}])
        self.assertEqual(events[-1][1]["reason"], "stale_client_observation")


class BridgeProcessFixture(unittest.TestCase):
    extra_flags = ()

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="s2-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        # AF_UNIX paths are limited to 104 bytes on macOS.
        self.path = self.root / "b.sock"
        self.log = (self.root/"bridge.log").open("w+")
        self.addCleanup(self.log.close)
        self.process = subprocess.Popen([sys.executable, "-m", "mac.bridge", "--synthetic",
            "--encoder", "libx264", "--socket", str(self.path), "--root", str(self.root/"records"),
            "--seconds", "30", "--segment-seconds", "1", "--min-free-gib", "0", *self.extra_flags],
            stdout=self.log, stderr=subprocess.STDOUT, start_new_session=True)
        self.addCleanup(self.cleanup)
        deadline = time.monotonic()+10
        while time.monotonic() < deadline:
            if self.path.exists():
                try:
                    with BridgeClient(self.path) as client:
                        self.info = client.status()
                        client.observe()
                    return
                except (OSError, EOFError, RuntimeError):
                    pass
            if self.process.poll() is not None:
                break
            time.sleep(.05)
        self.log.seek(0)
        self.fail(self.log.read())

    def cleanup(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait(timeout=5)


class RecentFrameProcessTests(BridgeProcessFixture):
    extra_flags = ("--retain-recent-frames",)

    def test_opt_in_exact_history_over_synthetic_socket(self):
        with BridgeClient(self.path) as client:
            # FFmpeg can emit more than the 16-frame history in its initial
            # burst. Check eviction, then test exact recovery at normal pace.
            startup = client.observe()
            settled = client.observe(after_index=startup.index + self.info["capture"]["fps"])
            self.assertGreaterEqual(settled.index - startup.index, 16)
            with self.assertRaisesRegex(RuntimeError, "unavailable in recent buffer"):
                client.retained_frame(startup.index)
            self.assertIsNone(client.frame_id)
            first = client.observe(after_index=settled.index)
            subsequent = client.observe(after_index=first.index)
            self.assertGreater(subsequent.index, first.index)
            recovered = client.retained_frame(first.index)
            self.assertEqual(first, recovered)
            self.assertIsNone(client.frame_id)
            self.assertIsNone(recovered.capture_monotonic_ns)
            self.assertGreater(recovered.received_monotonic_ns, 0)
            client.request("stop")
        self.assertEqual(self.process.wait(timeout=15), 0)


class BridgeProcessTests(BridgeProcessFixture):
    def test_clients_can_idle_and_reconnect_while_capture_continues(self):
        with BridgeClient(self.path) as first:
            frame = first.observe()
            self.assertEqual(len(frame.rgb), frame.width*frame.height*3)
            self.assertTrue(any(first.audio().pcm_s16le))
            time.sleep(1.1)
            following = first.observe(after_index=frame.index)
            self.assertGreater(following.index, frame.index)
            with self.assertRaisesRegex(RuntimeError, "disabled"):
                first.acquire()
        with BridgeClient(self.path) as second:
            self.assertEqual(second.status()["bridge_id"], self.info["bridge_id"])
            self.assertGreaterEqual(second.observe().index, following.index)
            second.request("stop")
        self.assertEqual(self.process.wait(timeout=15), 0)
        record = Path(self.info["directory"])
        events = [json.loads(line) for line in (record/"events.jsonl").read_text().splitlines()]
        self.assertEqual(sum(e["event"]=="capture_started" for e in events), 1)
        self.assertGreaterEqual(len(list((record/"segments").glob("*.mp4"))), 2)
        self.assertEqual(json.loads((record/"session.json").read_text())["status"], "completed")

    def test_killed_worker_retries_without_restarting_recorder(self):
        create = subprocess.run([sys.executable, "-m", "mac.experiment", "create", "--goal", "IPC check",
            "--bridge", str(self.path), "--trial-seconds", "3", "--root", str(self.root/"experiments"),
            "--min-free-gib", "0"], capture_output=True, text=True, check=True, timeout=10)
        experiment = Path(create.stdout.strip())
        command = [sys.executable, "-m", "mac.experiment", "run", str(experiment)]
        owner = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            deadline = time.monotonic()+10
            while time.monotonic() < deadline:
                progress = list(experiment.glob("attempts/*/progress.json"))
                if progress:
                    info = json.loads(progress[0].read_text())
                    if info.get("steps", 0) > 0:
                        break
                time.sleep(.05)
            else:
                self.fail("worker did not start")
            os.kill(info["pid"], signal.SIGKILL)
            owner.communicate(timeout=15)
            self.assertNotEqual(owner.returncode, 0)
        finally:
            if owner.poll() is None:
                owner.kill()
                owner.communicate(timeout=5)
        with BridgeClient(self.path) as client:
            after_death = client.observe()
            self.assertEqual(client.status()["bridge_id"], self.info["bridge_id"])
        resumed = subprocess.run(command, capture_output=True, text=True, timeout=15)
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        with BridgeClient(self.path) as client:
            self.assertGreater(client.observe().index, after_death.index)
            client.request("stop")
        self.assertEqual(self.process.wait(timeout=15), 0)
        record = Path(self.info["directory"])
        events = [json.loads(line) for line in (record/"events.jsonl").read_text().splitlines()]
        self.assertEqual(sum(e["event"]=="capture_started" for e in events), 1)
        self.assertFalse(list(experiment.glob("attempts/*/sessions/*/media.mp4")))
        self.assertEqual(json.loads((experiment/"experiment.json").read_text())["completed_trials"], 1)

    def test_killed_bridge_retains_closed_parts_and_its_stale_socket_can_restart(self):
        with BridgeClient(self.path) as client:
            deadline = time.monotonic()+8
            while client.status()["uptime_s"] < 2.2 and time.monotonic() < deadline:
                time.sleep(.1)
        os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait(timeout=5)
        record = Path(self.info["directory"])
        part = next((record/"segments").glob("media-000000.mp4"))
        before = part.read_bytes()
        decoded = subprocess.run([find_ffmpeg(), "-v", "error", "-i", str(part),
            "-frames:v", "1", "-f", "null", "-"], capture_output=True, timeout=10)
        self.assertEqual(decoded.returncode, 0, decoded.stderr.decode())
        restarted = subprocess.run([sys.executable, "-m", "mac.bridge", "--synthetic", "--encoder", "libx264",
            "--socket", str(self.path), "--root", str(self.root/"records"), "--seconds", ".3",
            "--segment-seconds", "1", "--min-free-gib", "0"], capture_output=True, text=True, timeout=15)
        self.assertEqual(restarted.returncode, 0, restarted.stderr)
        self.assertEqual(part.read_bytes(), before)
        self.assertFalse(self.path.exists())

    def test_storage_limit_stops_without_removing_existing_recordings(self):
        path = self.root/"limited.sock"
        root = self.root/"limited"
        root.mkdir()
        marker = root/"keep.txt"
        marker.write_text("preserve")
        limited = subprocess.run([sys.executable, "-m", "mac.bridge", "--synthetic", "--encoder", "libx264",
            "--socket", str(path), "--root", str(root), "--seconds", "10", "--max-gib", ".000001",
            "--min-free-gib", "0"], capture_output=True, text=True, timeout=15)
        self.assertNotEqual(limited.returncode, 0)
        self.assertEqual(marker.read_text(), "preserve")
        info = json.loads(next(root.glob("*/bridge.json")).read_text())
        self.assertEqual(info["reason"], "storage_limit")
        self.assertFalse(path.exists())


if __name__ == "__main__":
    unittest.main()

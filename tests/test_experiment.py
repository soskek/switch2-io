"""Durability and actual worker-process failure/resume checks using synthetic A/V."""

from dataclasses import asdict
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid

from mac.capture import CaptureConfig, find_ffmpeg
from mac.experiment import provenance
from mac.experiment_store import (ExperimentStore, StorageLimit, atomic_json,
                                  exclusive_lock, read_json, sha256)


def config(**changes):
    cfg = dict(capture=asdict(CaptureConfig(synthetic=True, encoder="libx264", width=320,
                                          height=180, observation_width=160,
                                          observation_height=90, fps=20, fragmented=True)),
               controller_host=None, policy="mac.policies:observe", trial_seconds=.3,
               hz=10, checkpoint_seconds=.1, stall_seconds=3, seed=0,
               max_bytes=512*1024**2, min_free_bytes=0)
    cfg.update(changes)
    return cfg


class StoreTests(unittest.TestCase):
    def test_shared_wire_protocol_and_calibration_are_hashed_but_credentials_are_not(self):
        with tempfile.TemporaryDirectory() as root:
            root=Path(root).resolve()
            for name in ('mac/experiment.py','pico/uart_protocol.py','mac/calibration/signal.json','pico/settings.toml','uv.lock','pyproject.toml'):
                path=root/name;path.parent.mkdir(exist_ok=True,parents=True);path.write_text('initial')
            with patch('mac.experiment.__file__',str(root/'mac/experiment.py')):
                before=provenance('mac.policies:observe')['sources']
                path=root/'pico/uart_protocol.py';path.write_text('wire protocol changed')
                after=provenance('mac.policies:observe')['sources']
            self.assertNotEqual(before[str(path)],after[str(path)])
            self.assertIn(str(root/'mac/calibration/signal.json'),after)
            self.assertNotIn(str(root/'pico/settings.toml'),after)

    def make(self, root):
        return ExperimentStore.create(root, goal="test", config=config(), provenance={})

    def test_incomplete_checkpoint_never_replaces_published_generation(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make(root)
            original = store.checkpoint({"step": 1})
            artifact = Path(root) / "weights.bin"
            artifact.write_bytes(b"checkpoint weights")
            def interrupted_copy(source, destination):
                Path(destination).write_bytes(b"partial")
                raise OSError("interrupted copy")
            with patch("mac.experiment_store.shutil.copyfile", interrupted_copy):
                with self.assertRaises(OSError):
                    store.checkpoint({"step": 2}, artifacts={"model.bin": artifact})
            restored = store.load_checkpoint()
            self.assertEqual(restored["generation"], original)
            self.assertEqual(restored["state"], {"step": 1})

    def test_artifact_hash_and_invalid_state_protect_checkpoint(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make(root)
            artifact = Path(root) / "weights.bin"
            artifact.write_bytes(b"model bytes")
            generation = store.checkpoint({"step": 7}, artifacts={"model.bin": artifact})
            restored = store.load_checkpoint()
            self.assertEqual(restored["artifacts"]["model.bin"].read_bytes(), b"model bytes")
            with self.assertRaises(ValueError):
                store.checkpoint({"loss": float("nan")})
            self.assertEqual(store.load_checkpoint()["generation"], generation)
            restored["artifacts"]["model.bin"].write_bytes(b"corrupted")
            with self.assertRaisesRegex(ValueError, "ハッシュ"):
                store.load_checkpoint()

    def test_reconcile_keeps_interrupted_attempt_and_retries_same_trial(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make(root)
            first = store.new_attempt()
            store.reconcile()
            self.assertEqual(read_json(first / "attempt.json")["status"], "interrupted")
            second = store.new_attempt()
            metadata = read_json(second / "attempt.json")
            self.assertEqual((metadata["trial"], metadata["attempt"]), (1, 2))
            atomic_json(second / "result.json", {"status": "completed"})
            store.reconcile()
            self.assertEqual(store.manifest["completed_trials"], 1)
            store.reconcile()
            self.assertEqual(store.manifest["completed_trials"], 1)
            self.assertEqual(read_json(store.new_attempt() / "attempt.json")["trial"], 2)

    def test_exclusive_ownership_and_storage_limit_keep_existing_files(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make(root)
            with exclusive_lock(store.directory / ".lock"):
                with self.assertRaises(RuntimeError):
                    with exclusive_lock(store.directory / ".lock"):
                        self.fail("Two owners acquired one experiment")
            checkpoint = store.checkpoint({"keep": True})
            store.manifest["config"]["max_bytes"] = 1
            store.save()
            with self.assertRaises(StorageLimit):
                store.check_storage()
            self.assertEqual(store.load_checkpoint()["generation"], checkpoint)


class WorkerTests(unittest.TestCase):
    def setUp(self):
        try:
            find_ffmpeg()
        except RuntimeError:
            self.skipTest("FFmpeg is not installed")
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def make(self, **changes):
        cfg = config(**changes)
        return ExperimentStore.create(self.root, goal="synthetic process test", config=cfg,
                                      provenance=provenance(cfg["policy"]))

    def command(self, store, *args):
        return [sys.executable, "-m", "mac.experiment", "run", str(store.directory), *args]

    def launch(self, store, **kwargs):
        process = subprocess.Popen(self.command(store), stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, **kwargs)
        self.addCleanup(self.cleanup_process, process, store)
        return process

    @staticmethod
    def cleanup_process(process, store):
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=5)
        for path in store.directory.glob("attempts/*/progress.json"):
            pid = read_json(path)["pid"]
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def wait_running(self, store):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            for path in store.directory.glob("attempts/*/progress.json"):
                info = read_json(path)
                if info["phase"] == "running" and info["steps"] > 0:
                    return path.parent, info
            time.sleep(.05)
        logs = "\n".join(p.read_text()[-2000:] for p in store.directory.glob("attempts/*/worker.log"))
        self.fail("worker did not become ready: " + read_json(store.manifest_path).get("error", "") + "\n" + logs)

    def test_separate_processes_resume_state_and_preserve_previous_recordings(self):
        store = self.make()
        first = subprocess.run(self.command(store, "--trials", "2"), capture_output=True, text=True, timeout=20)
        self.assertEqual(first.returncode, 0, first.stderr)
        store = ExperimentStore(store.directory)
        self.assertEqual(store.manifest["completed_trials"], 2)
        old = store.load_checkpoint()
        media = list(store.directory.glob("attempts/*/sessions/*/media.mp4"))
        self.assertEqual(len(media), 2)
        hashes = {p: sha256(p) for p in media}
        second = subprocess.run(self.command(store), capture_output=True, text=True, timeout=20)
        self.assertEqual(second.returncode, 0, second.stderr)
        store = ExperimentStore(store.directory)
        self.assertEqual(store.manifest["completed_trials"], 3)
        self.assertGreater(store.load_checkpoint()["state"]["observations"], old["state"]["observations"])
        for path, digest in hashes.items():
            self.assertEqual(sha256(path), digest)
        for index, attempt in enumerate(store.attempts()):
            session_path = next((attempt.parent / "sessions").glob("*/session.json"))
            self.assertEqual(read_json(session_path)["status"], "completed")

    def test_stop_and_exclusive_run_preserve_checkpoint_for_retry(self):
        store = self.make(trial_seconds=10)
        process = self.launch(store)
        attempt, _ = self.wait_running(store)
        duplicate = subprocess.run(self.command(store), capture_output=True, text=True, timeout=5)
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertIn("使用中", duplicate.stderr)
        atomic_json(store.directory / "stop.request.json", {"reason": "test"})
        _, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, stderr)
        resumed = ExperimentStore(store.directory)
        self.assertEqual(resumed.manifest["status"], "stopped")
        self.assertIsNotNone(resumed.load_checkpoint()["generation"])
        self.assertTrue(next((attempt / "sessions").glob("*/media.mp4")).is_file())

    def test_parent_death_closes_worker_and_retains_resumable_state(self):
        store = self.make(trial_seconds=10)
        process = self.launch(store)
        attempt, _ = self.wait_running(store)
        process.kill()
        process.communicate(timeout=5)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                with exclusive_lock(store.directory / ".lock"):
                    break
            except RuntimeError:
                time.sleep(.05)
        else:
            self.fail("orphan worker kept the experiment locked")
        self.assertEqual(read_json(attempt / "result.json")["status"], "interrupted")
        store.reconcile()
        self.assertEqual(read_json(attempt / "attempt.json")["status"], "interrupted")
        self.assertIsNotNone(store.load_checkpoint()["generation"])
        session = next((attempt / "sessions").glob("*/session.json"))
        self.assertEqual(read_json(session)["status"], "failed")
        self.assertTrue((session.parent / "media.mp4").is_file())

    def test_storage_preflight_starts_no_worker_and_deletes_nothing(self):
        store = self.make(max_bytes=1024)
        marker = store.directory / "keep.txt"
        marker.write_text("keep me")
        result = subprocess.run(self.command(store), capture_output=True, text=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(ExperimentStore(store.directory).manifest["status"], "storage_limit")
        self.assertFalse(store.attempts())
        self.assertEqual(marker.read_text(), "keep me")

    def test_steps_continue_during_slow_checkpoint_persistence(self):
        name = "slow_copy_" + uuid.uuid4().hex
        (self.root / (name + ".py")).write_text(
            "import time\nfrom mac.experiment_store import ExperimentStore\n"
            "from mac.policies import ObservePolicy\n"
            "def create(context):\n"
            " original = ExperimentStore.checkpoint\n"
            " def slow(self, *args, **kwargs):\n"
            "  time.sleep(.5)\n  return original(self, *args, **kwargs)\n"
            " ExperimentStore.checkpoint = slow\n return ObservePolicy(context)\n")
        sys.path.insert(0, str(self.root))
        try:
            store = self.make(policy=name + ":create", trial_seconds=1.6, hz=20)
        finally:
            sys.path.remove(str(self.root))
        environment = dict(os.environ, PYTHONPATH=str(self.root) + os.pathsep + os.environ.get("PYTHONPATH", ""))
        result = subprocess.run(self.command(store), capture_output=True, text=True,
                                env=environment, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        events = [json.loads(line) for line in next(store.directory.glob(
            "attempts/*/sessions/*/events.jsonl")).read_text().splitlines()]
        submission = next(e for e in events if e["event"] == "checkpoint_submitted")
        commit = next(e for e in events if e["event"] == "checkpoint")
        while_copying = [e for e in events if e["event"] == "policy_step" and
                        submission["host_monotonic_ns"] < e["host_monotonic_ns"] < commit["host_monotonic_ns"]]
        self.assertGreaterEqual(len(while_copying), 4)
        self.assertGreaterEqual(commit["persistence_ms"], 500)
        steps = [e for e in events if e["event"] == "policy_step"]
        self.assertEqual(store.load_checkpoint()["state"]["observations"], len(steps))
        self.assertTrue(all(e["observation_age_ms"] >= 0 for e in steps))

    def test_background_checkpoint_failure_fails_worker_and_retains_previous_state(self):
        name = "bad_copy_" + uuid.uuid4().hex
        (self.root / (name + ".py")).write_text(
            "from mac.experiment_store import ExperimentStore\n"
            "from mac.policies import ObservePolicy\n"
            "def create(context):\n"
            " def fail(*args, **kwargs): raise OSError('test storage failure')\n"
            " ExperimentStore.checkpoint = fail\n return ObservePolicy(context)\n")
        sys.path.insert(0, str(self.root))
        try:
            store = self.make(policy=name + ":create", trial_seconds=2)
        finally:
            sys.path.remove(str(self.root))
        previous = store.checkpoint({"observations": 7})
        environment = dict(os.environ, PYTHONPATH=str(self.root) + os.pathsep + os.environ.get("PYTHONPATH", ""))
        result = subprocess.run(self.command(store), capture_output=True, text=True,
                                env=environment, timeout=15)
        self.assertNotEqual(result.returncode, 0)
        outcome = read_json(next(store.directory.glob("attempts/*/result.json")))
        self.assertEqual(outcome["status"], "failed")
        self.assertIn("test storage failure", outcome["error"])
        self.assertEqual(store.load_checkpoint()["generation"], previous)
        self.assertTrue(next(store.directory.glob("attempts/*/sessions/*/media.mp4")).is_file())

    def test_stalled_policy_is_interrupted_and_recording_is_finalized(self):
        name = "stalled_" + uuid.uuid4().hex
        (self.root / (name + ".py")).write_text(
            "import time\nclass Policy:\n def step(self, frame): time.sleep(60)\n"
            " def checkpoint(self): return {'state':{}}\n"
            "def create(context): return Policy()\n")
        sys.path.insert(0, str(self.root))
        try:
            store = self.make(policy=name + ":create", trial_seconds=10, stall_seconds=.5)
        finally:
            sys.path.remove(str(self.root))
        environment = dict(os.environ, PYTHONPATH=str(self.root) + os.pathsep + os.environ.get("PYTHONPATH", ""))
        result = subprocess.run(self.command(store), capture_output=True, text=True,
                                env=environment, timeout=15)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("stalled", ExperimentStore(store.directory).manifest["error"])
        session = next(store.directory.glob("attempts/*/sessions/*/session.json"))
        self.assertEqual(read_json(session)["status"], "failed")
        self.assertTrue((session.parent / "media.mp4").is_file())

    def test_killed_worker_leaves_completed_video_fragments_readable(self):
        store = self.make(trial_seconds=10)
        process = self.launch(store)
        attempt, info = self.wait_running(store)
        deadline = time.monotonic() + 8
        while info.get("elapsed_s", 0) < 2 and time.monotonic() < deadline:
            time.sleep(.1)
            info = read_json(attempt / "progress.json")
        self.assertGreaterEqual(info.get("elapsed_s", 0), 2)
        os.kill(info["pid"], signal.SIGKILL)
        process.communicate(timeout=10)
        self.assertNotEqual(process.returncode, 0)
        media = next((attempt / "sessions").glob("*/media.mp4"))
        decoded = subprocess.run([find_ffmpeg(), "-hide_banner", "-loglevel", "error",
                                  "-i", str(media), "-frames:v", "1", "-f", "null", "-"],
                                 capture_output=True, timeout=5)
        self.assertEqual(decoded.returncode, 0, decoded.stderr.decode())


if __name__ == "__main__":
    unittest.main()

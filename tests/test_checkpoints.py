"""Slow and failed persistence must not stall steps or corrupt the latest state."""

from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from mac.checkpoints import CheckpointWriter
from mac.experiment_store import ExperimentStore


class CheckpointWriterTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.store = ExperimentStore.create(temporary.name, goal="persistence check",
            config={"max_bytes": 1024**2, "min_free_bytes": 0}, provenance={})

    def test_blocked_copy_leaves_caller_free_and_freezes_json_until_publication(self):
        previous = self.store.checkpoint({"steps": [0]})
        copying, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        original = self.store.checkpoint

        def slow_copy(*args, **kwargs):
            copying.set()
            if not release.wait(3):
                raise TimeoutError("test copy was never released")
            return original(*args, **kwargs)

        with patch.object(self.store, "checkpoint", slow_copy), CheckpointWriter(
                self.store, attempt="test") as writer:
            state = {"steps": [1]}
            writer.submit({"state": state}, steps=1)
            self.assertTrue(copying.wait(2))
            state["steps"].append(2)
            for _ in range(50):
                self.assertIsNone(writer.poll())
            self.assertEqual(self.store.load_checkpoint()["generation"], previous)
            with self.assertRaises(RuntimeError):
                writer.submit({"state": {}}, steps=2)
            release.set()
            commit = writer.poll(wait=True)
            self.assertEqual(commit.steps, 1)
            self.assertFalse(writer.pending)
            self.assertEqual(self.store.load_checkpoint()["state"], {"steps": [1]})
            writer.submit({"state": {"steps": [3]}}, steps=3)
        self.assertEqual(self.store.load_checkpoint()["state"], {"steps": [3]})
        with self.assertRaises(RuntimeError):
            writer.submit({"state": {}}, steps=4)

    def test_copy_error_reaches_caller_without_replacing_previous_checkpoint(self):
        previous = self.store.checkpoint({"keep": True})
        artifact = self.store.directory / "weights.bin"
        artifact.write_bytes(b"model")

        def failed_copy(source, destination):
            Path(destination).write_bytes(b"partial")
            raise OSError("disk failure")

        with patch("mac.experiment_store.shutil.copyfile", failed_copy):
            with self.assertRaisesRegex(OSError, "disk failure"):
                with CheckpointWriter(self.store, attempt="test") as writer:
                    writer.submit({"state": {}, "artifacts": {"model.bin": artifact}}, steps=2)
        self.assertEqual(self.store.load_checkpoint()["generation"], previous)

    def test_interrupting_wait_does_not_forget_inflight_writer(self):
        copying, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        original = self.store.checkpoint

        def slow_copy(*args, **kwargs):
            copying.set()
            if not release.wait(3):
                raise TimeoutError("test copy was never released")
            return original(*args, **kwargs)

        with patch.object(self.store, "checkpoint", slow_copy), CheckpointWriter(
                self.store, attempt="test") as writer:
            writer.submit({"state": {"step": 1}}, steps=1)
            self.assertTrue(copying.wait(2))
            with patch.object(writer._future, "result", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    writer.poll(wait=True)
            self.assertTrue(writer.pending)
            release.set()
        self.assertEqual(self.store.load_checkpoint()["state"], {"step": 1})


if __name__ == "__main__":
    unittest.main()

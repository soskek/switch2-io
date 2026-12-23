import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from mac.experiment_store import utc_now
from mac.recording_pool import create_pool, status_pool, trim_pool


class RecordingPoolTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.pool = self.root / "pool"
        self.journal = self.root / "trim.jsonl"
        create_pool(self.pool, max_gib=4 / 2**30, keep_recent=1)
        self.old = self.capture("20261129T000001Z")
        self.latest = self.capture("20261129T000002Z")
        self.pin = self.old / "records/recording/segments/video-000000.mp4"
        self.candidate = self.old / "records/recording/segments/audio-000000.wav"

    def capture(self, name):
        capture = self.pool / "captures" / name
        recording = capture / "records/recording"
        segments = recording / "segments"
        segments.mkdir(parents=True)
        (segments / "video-000000.mp4").write_bytes(b"vv")
        (segments / "audio-000000.wav").write_bytes(b"aa")
        self.write(recording / "session.json", status="completed", created_utc=utc_now())
        self.write(capture / "state.json", phase="completed", bridge_returncode=0)
        self.write(capture / "readback.json", status="verified", directory=str(recording),
                   quality_issues=[])
        return capture

    def write(self, path, **fields):
        path.write_text(json.dumps(fields), encoding="utf-8")

    def review(self):
        self.write(self.old / "retention-review.json", reviewed=True, reason="inspected",
                   keep_media=[str(self.pin.relative_to(self.old))])

    def test_status_is_read_only_and_trim_retains_pins_and_latest(self):
        self.review()
        self.assertEqual(status_pool(self.pool)["remaining_media_bytes"], 8)
        self.assertFalse((self.pool / ".trim.lock").exists())
        self.assertTrue(self.candidate.exists())
        result = trim_pool(self.pool, self.journal)
        self.assertEqual(result["remaining_media_bytes"], 6)
        self.assertFalse(result["can_start_capture"])
        self.assertTrue(self.pin.exists())
        self.assertFalse(self.candidate.exists())
        self.assertTrue((self.old / "readback.json").exists())
        self.assertEqual(len(list(self.latest.rglob("*.mp4"))), 1)
        removed, completed = map(json.loads, self.journal.read_text().splitlines())
        self.assertEqual(removed["sha256"], hashlib.sha256(b"aa").hexdigest())
        self.assertEqual(completed, result)

    def test_external_reference_protects_media_and_new_reference_aborts(self):
        self.review()
        snapshots = iter((set(), {self.candidate}))
        with self.assertRaisesRegex(ValueError, "became protected"):
            trim_pool(self.pool, self.journal, load_protected=lambda: next(snapshots))
        self.assertTrue(self.candidate.exists())
        self.assertFalse(self.journal.exists())
        result = trim_pool(self.pool, self.journal, load_protected=lambda: {self.candidate})
        self.assertEqual(result["removed_bytes"], 0)

    def test_generic_command_cannot_trim_a_pool_that_needs_an_adapter(self):
        policy = json.loads((self.pool / "policy.json").read_text())
        policy["schema"] = "another-owner-pool"
        self.write(self.pool / "policy.json", **policy)
        with self.assertRaisesRegex(ValueError, "invalid recording pool policy"):
            trim_pool(self.pool, self.journal)
        self.assertTrue(self.candidate.exists())
        self.assertFalse(self.journal.exists())


if __name__ == "__main__":
    unittest.main()

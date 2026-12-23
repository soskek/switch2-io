"""Persist one immutable snapshot at a time without blocking control steps."""

from concurrent.futures import Future
from dataclasses import dataclass
import json
from pathlib import Path
import threading
import time


@dataclass(frozen=True)
class CheckpointCommit:
    generation: str
    steps: int
    persistence_ms: float


class CheckpointWriter:
    """Single writer; poll propagates failures and prevents unbounded queues.

    JSON is frozen before submission. Artifact files must remain unchanged until
    completion. The runner never calls policy.checkpoint again while pending, so
    a policy may reuse a file if it writes that file only in checkpoint().
    Snapshot creation by the policy is still synchronous.
    """

    def __init__(self, store, *, attempt):
        self.store = store
        self.attempt = attempt
        self._future = None
        self._closed = False
        self.last_commit = None

    @property
    def pending(self):
        return self._future is not None

    def submit(self, snapshot, *, steps):
        if self._closed or self.pending:
            raise RuntimeError("checkpoint writer is closed or already pending")
        state = json.loads(json.dumps(snapshot["state"], allow_nan=False))
        artifacts = {name: Path(path).resolve() for name, path in snapshot.get("artifacts", {}).items()}
        future = Future()
        self._future = future

        def persist():
            started = time.monotonic_ns()
            try:
                generation = self.store.checkpoint(state, artifacts=artifacts, attempt=self.attempt)
                future.set_result(CheckpointCommit(
                    generation, steps, (time.monotonic_ns() - started) / 1e6))
            except BaseException as error:
                future.set_exception(error)

        # The supervisor bounds finalization and kills the worker process group
        # if storage hangs. A daemon must not keep an otherwise dead worker alive.
        threading.Thread(target=persist, name="checkpoint-writer", daemon=True).start()

    def poll(self, *, wait=False):
        if self._future is None or not (wait or self._future.done()):
            return None
        future = self._future
        try:
            commit = future.result()
        except BaseException:
            if future.done():
                self._future = None
            raise
        self._future = None
        self.last_commit = commit
        return commit

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._closed = True
        try:
            self.poll(wait=True)
        except BaseException as error:
            if exc_value is None:
                raise
            exc_value.add_note(f"checkpoint finalization also failed: {error}")

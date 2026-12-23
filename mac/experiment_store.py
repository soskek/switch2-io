"""Durable experiment metadata, exclusive ownership, and immutable checkpoints."""

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import uuid


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def atomic_json(path, value):
    path = Path(path)
    temporary = path.with_name("." + path.name + "." + uuid.uuid4().hex + ".tmp")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


@contextmanager
def exclusive_lock(path):
    path = Path(path)
    with path.open("a+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(f"別のプロセスが使用中です: {path}") from error
        # Closing the parent's fd must not unlock a still-running child.
        # flock is released once every inherited copy is closed.
        yield stream.fileno()


def directory_bytes(directory):
    total = 0
    for root, dirs, files in os.walk(directory, followlinks=False):
        dirs[:] = [name for name in dirs if not (Path(root) / name).is_symlink()]
        for name in files:
            path = Path(root) / name
            try:
                if not path.is_symlink():
                    total += path.stat().st_size
            except FileNotFoundError:
                pass  # An atomic replacement may race a read-only status scan.
    return total


class StorageLimit(RuntimeError):
    pass


class ExperimentStore:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        self.manifest_path = self.directory / "experiment.json"
        self.manifest = read_json(self.manifest_path)
        if self.manifest.get("schema_version") != 1:
            raise ValueError("未対応のexperiment schemaです。")

    @classmethod
    def create(cls, root, *, goal, config, provenance):
        name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
        directory = Path(root).resolve() / name
        directory.mkdir(parents=True, exist_ok=False)
        (directory / "attempts").mkdir()
        (directory / "checkpoints").mkdir()
        atomic_json(directory / "experiment.json", dict(
            schema_version=1, created_utc=utc_now(), goal=goal, config=config,
            provenance=[provenance], status="ready", completed_trials=0,
        ))
        return cls(directory)

    def save(self, **fields):
        self.manifest.update(fields, updated_utc=utc_now())
        atomic_json(self.manifest_path, self.manifest)

    def journal(self, event, **fields):
        with (self.directory / "journal.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(dict(event=event, utc=utc_now(), **fields),
                                    ensure_ascii=False, allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    def attempts(self):
        return sorted((self.directory / "attempts").glob("*/attempt.json"))

    def reconcile(self):
        """Recover parent bookkeeping after the previous owner has exited."""
        completed = set()
        for path in self.attempts():
            attempt = read_json(path)
            if attempt["status"] in ("running", "interrupted"):
                result_path = path.parent / "result.json"
                result = read_json(result_path) if result_path.exists() else {}
                # A worker commits success only after Session has closed A/V.
                if attempt["status"] == "running" or result.get("status") == "completed":
                    attempt.update(status="completed" if result.get("status") == "completed"
                                   else "interrupted", recovered_utc=utc_now())
                    atomic_json(path, attempt)
            if attempt["status"] == "completed":
                completed.add(attempt["trial"])
        count = 0
        while count + 1 in completed:
            count += 1
        self.save(completed_trials=count)

    def new_attempt(self):
        trial = self.manifest["completed_trials"] + 1
        count = sum(read_json(path)["trial"] == trial for path in self.attempts()) + 1
        directory = self.directory / "attempts" / f"trial-{trial:06d}-attempt-{count:03d}"
        directory.mkdir(exist_ok=False)
        atomic_json(directory / "attempt.json", dict(
            trial=trial, attempt=count, status="running", created_utc=utc_now(),
            config=self.manifest["config"], provenance_index=len(self.manifest["provenance"])-1,
        ))
        return directory

    def check_storage(self, reserve=0):
        config = self.manifest["config"]
        used = directory_bytes(self.directory)
        free = shutil.disk_usage(self.directory).free
        if used + reserve > config["max_bytes"]:
            raise StorageLimit(f"実験の容量上限: used={used}, reserve={reserve}, max={config['max_bytes']}")
        if free - reserve < config["min_free_bytes"]:
            raise StorageLimit(f"空き容量不足: free={free}, reserve={reserve}, min_free={config['min_free_bytes']}")
        return dict(used_bytes=used, free_bytes=free)

    def checkpoint(self, state, *, artifacts=None, attempt=None):
        # Write a generation completely before publishing the latest pointer.
        encoded = json.dumps(state, allow_nan=False)
        self.check_storage(reserve=sum(Path(p).stat().st_size for p in (artifacts or {}).values())
                           + len(encoded.encode()) + 4096)
        name = uuid.uuid4().hex
        temporary = self.directory / "checkpoints" / ("." + name + ".tmp")
        temporary.mkdir(exist_ok=False)
        files = {}
        for filename, source in (artifacts or {}).items():
            if not filename or Path(filename).name != filename or filename in (".", "..", "checkpoint.json"):
                raise ValueError("checkpoint artifact名は単一のファイル名にしてください。")
            destination = temporary / filename
            shutil.copyfile(source, destination)
            with destination.open("rb") as stream:
                os.fsync(stream.fileno())
            files[filename] = dict(sha256=sha256(destination), bytes=destination.stat().st_size)
        metadata = dict(schema_version=1, created_utc=utc_now(), state=state,
                        artifacts=files, attempt=attempt)
        atomic_json(temporary / "checkpoint.json", metadata)
        self.check_storage()
        destination = temporary.with_name(name)
        temporary.rename(destination)
        sync_directory(destination.parent)
        atomic_json(self.directory / "latest.json", dict(
            generation=name, metadata_sha256=sha256(destination / "checkpoint.json")))
        return name

    def load_checkpoint(self):
        path = self.directory / "latest.json"
        if not path.exists():
            return dict(state={}, artifacts={}, generation=None)
        pointer = read_json(path)
        name = pointer["generation"]
        if len(name) != 32 or any(c not in "0123456789abcdef" for c in name):
            raise ValueError("checkpoint generationが不正です。")
        directory = self.directory / "checkpoints" / name
        metadata_path = directory / "checkpoint.json"
        if sha256(metadata_path) != pointer["metadata_sha256"]:
            raise ValueError("checkpoint metadataのハッシュが一致しません。")
        metadata = read_json(metadata_path)
        artifacts = {}
        for filename, info in metadata["artifacts"].items():
            if Path(filename).name != filename:
                raise ValueError("checkpoint artifact名が不正です。")
            path = directory / filename
            if sha256(path) != info["sha256"]:
                raise ValueError(f"checkpoint artifactのハッシュが一致しません: {filename}")
            artifacts[filename] = path
        return dict(state=metadata["state"], artifacts=artifacts, generation=name)

"""Opt-in capacity management for new, closed and reviewed recordings."""

import argparse
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path

from .experiment_store import exclusive_lock, read_json, sha256, sync_directory, utc_now


SCHEMA = "reviewed-recording-pool-v1"
GIB = 2**30


def create_pool(path, *, max_gib=8, keep_recent=2, _schema=SCHEMA):
    max_bytes = max_gib * GIB
    if not math.isfinite(max_bytes) or max_bytes < 1:
        raise ValueError("storage budget must be at least one byte")
    if type(keep_recent) is not int or keep_recent < 1:
        raise ValueError("keep_recent must be a positive integer")
    path = Path(path)
    path.mkdir(exist_ok=False)
    (path / "captures").mkdir()
    with (path / "policy.json").open("x", encoding="utf-8") as stream:
        json.dump(dict(schema=_schema, created_utc=utc_now(), max_bytes=int(max_bytes),
                       keep_recent=keep_recent, historical_enrollment=False), stream, indent=2)
        stream.write("\n")


def _regular(root, path):
    relative = path.relative_to(root)
    if ".." in relative.parts or path.resolve() != path or not path.is_file():
        raise ValueError(f"expected a regular file inside the pool: {path}")
    return path


def _directory(path):
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"expected a pool directory: {path}")
    return path


def _time(value):
    time = datetime.fromisoformat(value)
    if time.utcoffset() is None:
        raise ValueError("recording times must include a timezone")
    return time


def _read_pool(path, schema):
    root = _directory(Path(path)).resolve()
    policy = read_json(_regular(root, root / "policy.json"))
    if (policy.get("schema") != schema or policy.get("historical_enrollment") is not False
            or type(policy.get("max_bytes")) is not int or policy["max_bytes"] < 1
            or type(policy.get("keep_recent")) is not int or policy["keep_recent"] < 1):
        raise ValueError("invalid recording pool policy")
    _time(policy["created_utc"])
    return root, policy


def media_files(root, capture):
    result = []
    for recording in _directory(capture / "records").iterdir():
        _directory(recording)
        for kind in ("segments", "muxed"):
            folder = recording / kind
            if folder.exists() or folder.is_symlink():
                result.extend(_regular(root, p) for p in _directory(folder).iterdir()
                              if p.suffix in (".mp4", ".wav"))
    return sorted(result)


def _inventory(root):
    # Capture identifiers use UTC time prefixes, so name order is capture order.
    captures = sorted(_directory(root / "captures").iterdir())
    return [(capture, media_files(root, _directory(capture))) for capture in captures]


def _status(total, policy):
    limit = policy["max_bytes"]
    return dict(remaining_media_bytes=total, max_bytes=limit, can_start_capture=total <= limit,
                physical_av_sync_guaranteed=False)


def status_pool(path, *, _schema=SCHEMA):
    """Report current media usage without creating files or evicting anything."""
    root, policy = _read_pool(path, _schema)
    total = sum(p.stat().st_size for _, files in _inventory(root) for p in files)
    return _status(total, policy)


def _review(root, capture, files, pool_created):
    review_path = capture / "retention-review.json"
    if not review_path.exists() and not review_path.is_symlink():
        return None
    bindings = {}

    def load(path):
        data = _regular(root, path).read_bytes()
        bindings[path] = hashlib.sha256(data).hexdigest()
        return json.loads(data)

    review = load(review_path)
    if review.get("reviewed") is not True or not review.get("reason", "").strip():
        return None
    state = load(capture / "state.json")
    if (state.get("phase") != "completed" or state.get("error")
            or state.get("bridge_returncode") != 0):
        raise ValueError("capture owner is not successfully completed")
    recordings = list((capture / "records").iterdir())
    if len(recordings) != 1:
        raise ValueError("review must identify exactly one recording")
    recording = recordings[0]
    session = load(recording / "session.json")
    if session.get("status") != "completed" or _time(session["created_utc"]) < pool_created:
        raise ValueError("live, failed or historical capture cannot be evicted")
    verified = load(capture / "readback.json")
    if (verified.get("status") != "verified" or verified.get("quality_issues")
            or Path(verified["directory"]).resolve() != recording):
        raise ValueError("recording verification is missing, failed or for a different recording")
    names = review["keep_media"]
    if not isinstance(names, list) or any(not isinstance(name, str) or Path(name).is_absolute() for name in names):
        raise ValueError("keep_media must be a list of capture-relative paths")
    pins = {_regular(root, capture / name) for name in names}
    if not pins.issubset(files):
        raise ValueError("pin is not relative media in this capture")
    return pins, bindings


def _signature(path):
    stat = path.stat()
    return dict(size=stat.st_size, mtime_ns=stat.st_mtime_ns, inode=stat.st_ino, device=stat.st_dev)


def _log(stream, event):
    stream.write(json.dumps(event) + "\n")
    stream.flush()
    os.fsync(stream.fileno())


def trim_pool(path, journal, *, load_protected=None, _schema=SCHEMA):
    """Apply the pool policy. The owner supplies reviewed pins and any external references."""
    root, _ = _read_pool(path, _schema)
    lock = root / ".trim.lock"
    if lock.is_symlink():
        raise ValueError("symlink pool lock")
    with exclusive_lock(lock):
        return _trim(root, journal, load_protected, _schema)


def _trim(root, journal, load_protected, schema):
    _, policy = _read_pool(root, schema)
    created = _time(policy["created_utc"])
    protected = set() if load_protected is None else {Path(p).resolve() for p in load_protected()}
    rows = _inventory(root)
    total = sum(p.stat().st_size for _, files in rows for p in files)
    candidates = []
    for capture, files in rows[:-policy["keep_recent"]]:
        if total <= policy["max_bytes"]:
            break
        if not files:
            continue
        reviewed = _review(root, capture, files, created)
        if reviewed is None:
            continue
        pins, bindings = reviewed
        jobs = [(p, _signature(p)) for p in files if p not in pins and p not in protected]
        total -= sum(expected["size"] for _, expected in jobs)
        candidates.append((capture, bindings, jobs))
    if load_protected is not None:
        current = {Path(p).resolve() for p in load_protected()}
        if any(p in current for _, _, jobs in candidates for p, _ in jobs):
            raise ValueError("a removal candidate became protected")
    removed = 0
    with Path(journal).open("x", encoding="utf-8") as stream:
        for capture, bindings, jobs in candidates:
            review_sha = bindings[capture / "retention-review.json"]
            for p, expected in jobs:
                digest = sha256(_regular(root, p))
                if (any(sha256(_regular(root, f)) != check for f, check in bindings.items())
                        or _signature(p) != expected):
                    raise ValueError("capture or review changed during cleanup")
                _log(stream, dict(event="reviewed_media_eviction", path=str(p), sha256=digest,
                                  review_sha256=review_sha, **expected))
                if _signature(_regular(root, p)) != expected:
                    raise ValueError("media changed before eviction")
                p.unlink()
                sync_directory(p.parent)
                removed += expected["size"]
        result = dict(event="completed", removed_bytes=removed, **status_pool(root, _schema=schema))
        _log(stream, result)
    return result


def _protected_lists(manifests):
    for path in manifests:
        path = Path(path).resolve()
        files = read_json(path)["files"]
        if not isinstance(files, list) or any(not isinstance(entry, str) or not entry for entry in files):
            raise ValueError(f"expected a list of protected file paths: {path}")
        for entry in files:
            yield path.parent / entry


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    create = commands.add_parser("create")
    create.add_argument("pool")
    create.add_argument("--max-gib", required=True, type=float)
    create.add_argument("--keep-recent", default=2, type=int)
    status = commands.add_parser("status")
    status.add_argument("pool")
    trim = commands.add_parser("trim")
    trim.add_argument("pool")
    trim.add_argument("--journal", required=True)
    trim.add_argument("--protect-list", action="append", default=[], metavar="JSON")
    args = parser.parse_args()
    try:
        if args.action == "create":
            create_pool(args.pool, max_gib=args.max_gib, keep_recent=args.keep_recent)
            return
        if args.action == "status":
            result = status_pool(args.pool)
        else:
            result = trim_pool(args.pool, args.journal,
                               load_protected=lambda: _protected_lists(args.protect_list))
        print(json.dumps(result))
    except (KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    main()

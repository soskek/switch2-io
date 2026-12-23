"""Host-specific recording destination, configured outside version control."""

import json
import os
from pathlib import Path


RUNS = Path(__file__).resolve().parents[1] / "runs"


def external_runs(runs):
    """An absent configuration opts out. An unavailable configured disk is an error."""
    config = runs / "storage.json"
    if config.is_symlink():
        raise ValueError("storage.json must be a regular local file")
    try:
        settings = json.loads(config.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    if not isinstance(settings, dict) or not all(
        isinstance(settings.get(k), str) and settings[k].strip() for k in ("external_runs", "volume_id")
    ):
        raise ValueError("invalid recording volume configuration")
    base = Path(settings["external_runs"])
    if (not base.is_absolute() or base.resolve(strict=True) != base or not base.is_dir()
            or base.stat().st_dev == runs.stat().st_dev):
        raise ValueError("the configured recording volume is unavailable")
    marker = base / ".switch2ai-storage-id"
    if (marker.is_symlink() or not marker.is_file()
            or marker.read_text(encoding="ascii").strip() != settings["volume_id"]):
        raise ValueError("unexpected recording volume identity")
    return base


def recording_root(path, *, synthetic=False):
    """Route standard hardware outputs to the selected disk before creating files."""
    path = Path(os.path.abspath(path))
    if synthetic:
        return path.resolve()
    base = external_runs(RUNS)
    if base is None:
        return path.resolve()
    if path.is_relative_to(RUNS):
        relative = path.relative_to(RUNS)
        if not relative.parts:
            path = base / "sessions"
        elif relative.parts[0] in ("bridge", "quick", "experiments", "health"):
            path = base / relative
    resolved = path.resolve()
    if resolved.is_relative_to(base):
        if resolved != path:
            raise ValueError("recording destination contains a symbolic link")
        return resolved
    raise ValueError(f"select a recording directory under {base}")

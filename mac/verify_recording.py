"""Read back a completed segmented recording without changing its files.

    python -m mac.verify_recording <recording-directory> [--output new-report.json]

Counts decoded video frames and actual PCM samples against the capture log.
This does not establish valid HDMI content, physical A/V sync or input delivery.
"""

import argparse
from collections import deque
import json
import math
from pathlib import Path
import subprocess
import wave

from .capture import find_ffmpeg
from .event_log import verify_paired_logs
from .experiment_store import read_json, utc_now
from .media_segments import _part, video_timing_issues


def _frame_location(event):
    return {key: event.get(key) for key in
            ("frame_id", "source_pts_s", "capture_monotonic_ns", "received_monotonic_ns")}


def _uart_failure(event):
    """Older recordings could close successfully after a rejected release."""
    if event.get("event") == "human_station_input":
        event = event["record"]
    if event.get("event") == "client_event":
        kind = event.get("name")
        event = event.get("fields", {})
    else:
        kind = event.get("event")
    if kind == "controller_transport_failure":
        return event.get("transport") == "uart"
    if kind != "controller_send" or event.get("transport") != "uart":
        return False
    receipt = event.get("receipt") or {}
    return (event.get("success") is not True or receipt.get("result") != 0
            or receipt.get("usb_ready") is not True)


def decode_video(path, duration, *, embedded_audio=False):
    result = subprocess.run([
        find_ffmpeg(), "-nostdin", "-hide_banner", "-v", "error", "-xerror",
        "-stats_period", "5", "-progress", "pipe:1", "-i", str(path),
        "-map", "0:v:0", "-map", "0:a:0" if embedded_audio else "0:a?",
        "-fps_mode", "passthrough", "-enc_time_base:v", "demux", "-f", "null", "-",
    ], capture_output=True, text=True, timeout=max(30, duration*2+10))
    if result.returncode or result.stderr.strip():
        raise ValueError(f"{path.name}: decode failed: {result.stderr[-1500:]}")
    frames = [int(line.partition("=")[2]) for line in result.stdout.splitlines()
              if line.startswith("frame=")]
    if not frames or frames[-1] <= 0 or "progress=end" not in result.stdout:
        raise ValueError(f"{path.name}: no completed video decode")
    return frames[-1]


def verify(directory, *, inspect_failed=False, video_part=_part):
    directory = Path(directory).resolve()
    session = read_json(directory / "session.json")
    issues = []

    def quality_issue(message):
        if not inspect_failed:
            raise ValueError(message)
        issues.append(message)

    if session.get("status") != "completed":
        if session.get("status") != "failed" or not inspect_failed:
            raise ValueError("session is not completed; inspect its failure or stop recording first")
        issues.append("session failed: "+str(session.get("error",session.get("cleanup_errors",[]))))
    try:
        verify_paired_logs(directory, session)
    except ValueError as error:
        quality_issue(str(error))
    index = read_json(directory / "recording.json")
    if index.get("schema_version") != 1 or index.get("layout") != "continuous_segments":
        raise ValueError("only continuous_segments schema 1 is supported")
    if index.get("quality_status") != "passed" or session.get("cleanup_errors"):
        quality_issue("capture quality or cleanup failed; retain and inspect the raw files")
    log_quality = session.get('event_log_quality')
    if log_quality is not None and (log_quality.get('error') is not None
                                   or log_quality.get('pending_records') != 0):
        quality_issue('event log write failed or was not fully drained')
    video_log = session.get('video_quality', {}).get('stderr_log')
    if video_log is not None and (video_log.get('error') is not None
                                 or video_log.get('pending_records') != 0):
        quality_issue('FFmpeg raw log write failed or was not fully drained')
    for issue in video_timing_issues(directory, index["video"], video_part=video_part):
        quality_issue(issue)
    parts = directory / "segments"
    if parts.is_symlink():
        raise ValueError("segments directory cannot be a symlink")
    counts = dict(frames=0, audio_blocks=0, audio_samples=0, capture_starts=0,
                  controller_sends=0, forwarded_controller_sends=0, known_no_signal_events=0)
    recent_source_gaps = deque(maxlen=16)
    source_gap_events = 0
    previous_frame = pending_source_gap = None
    uart_failed = False
    with (directory / "events.jsonl").open() as stream:
        for line in stream:
            event = json.loads(line)
            kind = event["event"]
            if not uart_failed and _uart_failure(event):
                uart_failed = True
                quality_issue("UART controller command rejected or unacknowledged")
            if kind == "frame":
                if event["frame_id"] != counts["frames"]:
                    raise ValueError("frame IDs are missing, duplicated or out of order")
                counts["frames"] += 1
                if pending_source_gap is not None:
                    if pending_source_gap["logged_frame_id"] == event["frame_id"]:
                        pending_source_gap["after"] = _frame_location(event)
                    pending_source_gap = None
                previous_frame = event
            elif kind == "video_gap":
                source_gap_events += 1
                fid = event.get("frame_id")
                before = (_frame_location(previous_frame)
                          if previous_frame is not None and fid == previous_frame["frame_id"] + 1 else None)
                pending_source_gap = dict(logged_frame_id=fid, source_interval_s=event.get("source_interval_s"),
                                          before=before, after=None)
                recent_source_gaps.append(pending_source_gap)
            elif kind == "audio":
                if event["audio_id"] != counts["audio_blocks"]:
                    raise ValueError("audio IDs are missing, duplicated or out of order")
                counts["audio_blocks"] += 1
                counts["audio_samples"] += event["samples"]
            elif kind == "capture_started":
                counts["capture_starts"] += 1
            elif kind == "controller_send":
                counts["controller_sends"] += 1
            elif kind == "human_station_input" and event["record"]["event"] == "controller_send":
                counts["independent_controller_sends"] = counts.get("independent_controller_sends", 0) + 1
            elif kind == "human_station_input_tail":
                if (event.get("status") != "covered" or previous_frame is None
                        or event.get("end_ns") is None
                        or event["end_ns"] != previous_frame["capture_monotonic_ns"]):
                    quality_issue("independent input tail incomplete: " + str(event.get("status")))
            elif kind == "client_event" and event.get("name") == "controller_send":
                counts["forwarded_controller_sends"] += 1
            elif kind == "capture_signal_changed" and event.get("status") == "known_no_signal":
                counts["known_no_signal_events"] += 1
    for key in ("frames", "audio_blocks"):
        if counts[key] != session[key]:
            raise ValueError(f"{key}: event count differs from session manifest")
    if counts["capture_starts"] != 1:
        raise ValueError("expected exactly one capture start")
    videos, seen, previous = [], set(), None
    for part in index["video"]:
        name = part["path"]
        path = video_part(parts, name)
        start, end = part["source_start_s"], part["source_end_s"]
        if not (math.isfinite(start) and math.isfinite(end) and 0 <= start < end):
            raise ValueError(f"{name}: invalid video interval")
        if name in seen:
            raise ValueError(f"{name}: duplicate video part")
        seen.add(name)
        previous = end
        videos.append(dict(path=name, decoded_frames=decode_video(path, end-start,
            embedded_audio=index["audio_index"] is None and session["capture"]["audio_device"] is not None)))
    decoded_frames = sum(part["decoded_frames"] for part in videos)
    if not videos or decoded_frames != counts["frames"]:
        raise ValueError(f"decoded video count {decoded_frames} differs from logged {counts['frames']}")
    if {p.name for p in parts.glob("*.mp4")} != seen:
        raise ValueError("video files differ from the closed segment index")
    audio_parts, total_samples, previous, seen = [], 0, None, set()
    if index["audio_index"] is not None:
        if index["audio_index"] != "segments/audio.jsonl":
            raise ValueError("unsupported audio index path")
        quality = session["audio_quality"]
        if not quality or quality["gaps"] or quality["status_errors"]:
            quality_issue("native audio quality checks failed")
        if index["audio_quality"] != quality:
            raise ValueError("audio quality manifests disagree")
        with _part(parts, "audio.jsonl").open() as stream:
            for line in stream:
                part = json.loads(line)
                name = part["path"]
                start, end = part["first_capture_monotonic_ns"], part["end_capture_monotonic_ns"]
                if name in seen:
                    raise ValueError(f"{name}: duplicate WAV")
                if previous is not None and abs(start-previous) > 2_000_000:
                    quality_issue(f"{name}: audio timestamp discontinuity {(start-previous)/1e6:.3f} ms")
                seen.add(name)
                previous = end
                if (part["sample_rate"], part["channels"]) != (48000, 2):
                    raise ValueError(f"{name}: unsupported journal PCM format")
                if abs(end-start-round(part["samples"]/48000*1e9)) > 1:
                    raise ValueError(f"{name}: PCM sample count disagrees with its interval")
                with wave.open(str(_part(parts, name))) as source:
                    if source.getparams()[:3] != (2, 2, 48000):
                        raise ValueError(f"{name}: unsupported WAV format")
                    samples = 0
                    while data := source.readframes(48000):
                        if len(data) % 4:
                            raise ValueError(f"{name}: partial PCM sample")
                        samples += len(data)//4
                    if samples != source.getnframes() or samples != part["samples"]:
                        raise ValueError(f"{name}: WAV is truncated or sample count differs")
                total_samples += samples
                audio_parts.append(dict(path=name, samples=samples))
        if total_samples != quality["samples"] or total_samples != counts["audio_samples"]:
            raise ValueError("stored PCM sample count differs from capture log")
        if not audio_parts or {p.name for p in parts.glob("*.wav")} != seen:
            raise ValueError("WAV files differ from the closed audio index")
    return dict(schema_version=1, created_utc=utc_now(), directory=str(directory),
                status="failed" if issues else "verified", media_payload_status="verified",
                quality_issues=issues, source=session["source"], counts=counts,
                decoded_video_frames=decoded_frames, stored_pcm_samples=total_samples,
                video=videos, audio=audio_parts, video_quality=session.get("video_quality"),
                source_pts_gap_log=dict(events=source_gap_events, recent=list(recent_source_gaps)),
                limitations="Checks stored media against capture logs, not every source frame, valid HDMI content, audible game sound, physical A/V sync or controller delivery. Video PTS gaps are reported separately. Forwarded input events may coexist with a disabled bridge controller.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    parser.add_argument("--output", help="write a new JSON report; existing files are never replaced")
    parser.add_argument("--inspect-failed", action="store_true",
                        help="read closed failed recordings too; retain failed status and quality issues")
    args = parser.parse_args()
    try:
        result = verify(args.directory, inspect_failed=args.inspect_failed)
    except (OSError, ValueError, KeyError, TypeError, EOFError, wave.Error, subprocess.SubprocessError) as error:
        result = dict(status="failed", directory=str(Path(args.directory).resolve()), error=str(error))
    if args.output:
        with Path(args.output).open("x") as stream:
            stream.write(json.dumps(result, ensure_ascii=False, indent=2)+"\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["status"] == "verified" else 1


if __name__ == "__main__":
    raise SystemExit(main())

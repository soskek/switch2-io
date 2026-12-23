"""Record environment readiness without issuing gamepad input or changing settings.

    .venv/bin/python -m mac.doctor --bridge /tmp/switch2ai.sock --mps
    .venv/bin/python -m mac.doctor --probe --mps

Pico probing and GPU execution are opt-in. A successful probe is not USB input
delivery. Without a bridge this lists capture devices; it does not record them.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time
import uuid

from .bridge_client import BridgeClient
from .capture import find_ffmpeg, list_devices
from .experiment_store import atomic_json, exclusive_lock
from .pico_pad import DEFAULT_HOST, open_pad
from .session import hardware_lock_path
from .signal_health import inspect_signal
from .storage import recording_root


UART_PROBE_TIMEOUT_S = 8


def uart_probe_samples(host, events):
    with open_pad(host, timeout=.5, events=events) as pad:
        samples = []
        for index in range(3):
            if index:
                time.sleep(.05)
            samples.append(pad.probe())
    return samples


def bounded_uart_probe(host):
    # Only probes run in this child. No controller state can be left held by a timeout.
    try:
        completed = subprocess.run(
            [sys.executable, "-m", "mac.doctor", "--uart-probe-worker", host],
            capture_output=True, text=True, timeout=UART_PROBE_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired as error:
        lines = (error.stdout or b"").split(b"\n")[:-1]
        last_event = json.loads(lines[-1]) if lines else {}
        phase = last_event.get("phase", last_event.get("event", "worker_startup"))
        raise TimeoutError(f"UART probe timed out after {UART_PROBE_TIMEOUT_S}s ({phase})") from error
    if completed.returncode:
        error = completed.stderr.strip().splitlines()
        raise RuntimeError(error[-1] if error else f"UART probe worker exited {completed.returncode}")
    return json.loads(completed.stdout.splitlines()[-1])["samples_ms"]


def run_checks(*, bridge=None, probe=False, mps=False, host=DEFAULT_HOST, snapshot=None,
               pico_only=False):
    checks = {}
    bridge_status = None

    def check(name, function):
        started = time.monotonic_ns()
        checks[name] = dict(status="interrupted")
        try:
            value = function()
            checks[name] = dict(status="passed", details=value)
            return value
        except Exception as error:
            checks[name] = dict(status="failed", error=str(error))
        finally:
            checks[name]["elapsed_ms"] = (time.monotonic_ns()-started)/1e6

    def python():
        result = dict(system=platform.system(), architecture=platform.machine(), python=platform.python_version())
        if result["system"] == "Darwin" and result["architecture"] != "arm64":
            raise RuntimeError("Apple Silicon用のarm64 .venvで実行してください。制御CLIだけなら他のPythonでも動きます。")
        return result
    check("python", python)

    if bridge:
        def capture():
            nonlocal bridge_status
            with BridgeClient(bridge) as client:
                bridge_status = client.status()
                frame = client.observe()
                age_ms = (time.monotonic_ns()-(frame.capture_monotonic_ns or frame.received_monotonic_ns))/1e6
                if not 0 <= age_ms <= 500:
                    raise RuntimeError("bridge observation is stale or uses a different clock")
                audio = None
                if bridge_status["capture"]["audio_device"] is not None:
                    block = client.audio()
                    audio = dict(samples=block.samples, channels=block.channels, sample_rate=block.sample_rate)
                if snapshot:
                    frame.save_png(snapshot)
                signal = inspect_signal(frame, video_device=bridge_status["capture"].get("video_device", "UGREEN 15389"),
                                        synthetic=bridge_status["capture"]["synthetic"])
                latest_status = client.status()
                blocked = latest_status.get("signal_blocked",False)
                quality = latest_status.get("recording_quality",{})
                native_audio = quality.get("audio")
                if native_audio is None:
                    checks["audio_continuity_counters"] = dict(status="skipped",
                        reason="bridge has no live native audio quality counters")
                else:
                    checks["audio_continuity_counters"] = dict(
                        status="failed" if native_audio["gaps"] or native_audio["status_errors"] else "passed",
                        details=native_audio,
                        limitations="Observed counters only; not proof of audible game sound or future continuity.")
                signal["bridge_input_blocked"]=blocked
                checks["hdmi_signal"] = dict(status="failed" if signal["status"] == "known_no_signal" or blocked else "unverified",
                                             details=signal)
                return dict(source="synthetic" if bridge_status["capture"]["synthetic"] else "hardware",
                            bridge_id=bridge_status["bridge_id"], recording_directory=bridge_status["directory"],
                            frame_id=frame.index, observation_age_ms=age_ms, width=frame.width, height=frame.height,
                            audio=audio, snapshot=None if snapshot is None else str(Path(snapshot).resolve()))
        check("capture_observed", capture)
    elif not pico_only:
        def devices():
            ffmpeg = find_ffmpeg()
            available = list_devices(ffmpeg)
            selected = {kind:[d for d in available[kind] if d["name"] == "UGREEN 15389"] for kind in ("video","audio")}
            if any(len(matches) != 1 for matches in selected.values()):
                raise RuntimeError("UGREEN 15389の映像・音声を一意に列挙できません。mac.session devicesで確認してください。")
            return dict(ffmpeg=ffmpeg, devices=selected, observation_tested=False)
        check("capture_enumerated", devices)

    link_name = "pico_uart" if host.startswith("uart:") else "pico_udp"
    if not (probe or pico_only):
        checks[link_name] = dict(status="skipped", reason="--probe was not specified")
    elif bridge:
        checks[link_name] = dict(status="skipped", reason="bridge owns hardware; run standalone probes after stopping it")
    else:
        def network():
            with exclusive_lock(hardware_lock_path()):
                if link_name == "pico_uart":
                    values = bounded_uart_probe(host)
                else:
                    values = []
                    for _ in range(3):
                        with open_pad(host, timeout=.5) as pad:
                            values.append(pad.probe())
                        time.sleep(.05)
            return dict(host=host, responses=3, samples=3, rtt_median_ms=statistics.median(values),
                        rtt_max_ms=max(values), input_delivery_tested=False)
        check(link_name, network)

    if not mps:
        checks["mps"] = dict(status="skipped", reason="--mps was not specified")
    else:
        def gpu():
            import torch
            if not torch.backends.mps.is_available():
                raise RuntimeError("MPS unavailable; use arm64 Python with an MPS-enabled build of PyTorch")
            with torch.inference_mode():
                matrix = torch.ones(16,16,device="mps")
                result = matrix @ matrix
                torch.mps.synchronize()
                error = (result.cpu()-16).abs().max().item()
            if error != 0:
                raise RuntimeError("MPS matrix check produced an unexpected result")
            return dict(torch_version=torch.__version__, device="mps", max_abs_error=error,
                        game_learning=False)
        check("mps", gpu)
    return dict(schema_version=1, created_utc=datetime.now(timezone.utc).isoformat(),
                passed=all(value["status"] != "failed" for value in checks.values()), checks=checks,
                controller_input_sent=False, network_settings_changed=False,
                limitations="Skipped/unverified checks are not evidence of readiness. Enumeration is not capture; receiving RGB/PCM does not prove valid HDMI content or audible game sound. Only the calibrated No Signal OSD is recognized. Pico replies only confirm communication with the Pico. Verify input on the Switch screen.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bridge")
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--pico-only", action="store_true", help="probe Pico without opening capture or MPS")
    parser.add_argument("--mps", action="store_true")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--root", default="runs/health")
    parser.add_argument("--uart-probe-worker", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.uart_probe_worker is not None:
        if not args.uart_probe_worker.startswith("uart:/dev/"):
            parser.error("UART probe requires an explicit UART device")

        def emit(event, **fields):
            print(json.dumps(dict(event=event, **fields)), flush=True)

        emit("uart_probe_result", samples_ms=uart_probe_samples(args.uart_probe_worker, emit))
        return 0
    if args.pico_only and (args.bridge or args.mps):
        parser.error("--pico-only cannot be combined with --bridge or --mps")
    name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:6]
    directory = (recording_root(args.root) if args.bridge else Path(args.root).resolve()) / name
    directory.mkdir(parents=True,exist_ok=False)
    result = run_checks(bridge=args.bridge, probe=args.probe,
                        mps=args.mps, host=args.host, pico_only=args.pico_only,
                        snapshot=directory/"observation.png" if args.bridge else None)
    path = directory/"health.json"
    atomic_json(path, result)
    if args.pico_only:
        link_name = "pico_uart" if args.host.startswith("uart:") else "pico_udp"
        link = result["checks"][link_name]
        print(json.dumps(dict(path=str(path), transport=link_name, status=link["status"],
                              error=link.get("error"), passed=result["passed"],
                              switch_input_tested=False), ensure_ascii=False))
    else:
        print(json.dumps(dict(directory=str(directory),**result),ensure_ascii=False,indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Bounded trials, checkpoint/resume, storage limits, and worker supervision.

    python -m mac.experiment create --goal '入出力と再開の確認' --synthetic
    python -m mac.experiment run runs/experiments/EXPERIMENT --trials 2
    python -m mac.experiment status runs/experiments/EXPERIMENT
"""

from dataclasses import asdict
import importlib
import importlib.util
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
from types import SimpleNamespace

from .capture import CaptureConfig
from .bridge_client import BridgeClient, BridgeSession
from .checkpoints import CheckpointWriter
from .experiment_store import (ExperimentStore, StorageLimit, atomic_json,
                               directory_bytes, exclusive_lock, read_json, sha256, utc_now)
from .pico_pad import DEFAULT_HOST, open_pad
from .session import Session, hardware_lock_path
from .storage import recording_root


def provenance(policy):
    module, separator, name = policy.partition(":")
    if not separator or not name:
        raise ValueError("policyはmodule:factory形式にしてください。")
    spec = importlib.util.find_spec(module)
    if spec is None or not spec.origin or not Path(spec.origin).is_file():
        raise ValueError("policy moduleのソースが見つかりません。")
    root = Path(__file__).resolve().parents[1]
    paths = (list((root / "mac").glob("*.py")) + list((root / "pico").glob("*.py"))
             + list((root / "mac/calibration").glob("*.json"))
             + [root / "pyproject.toml", root / "uv.lock", Path(spec.origin)])
    sources = {str(path.resolve()): sha256(path) for path in paths}
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root,
                              capture_output=True, text=True)
    return dict(created_utc=utc_now(), git_commit=revision.stdout.strip(), sources=sources)


def worker(directory, attempt_directory):
    store = ExperimentStore(directory)
    attempt_directory = Path(attempt_directory)
    attempt_metadata = read_json(attempt_directory / "attempt.json")
    cfg = attempt_metadata["config"]
    progress = attempt_directory / "progress.json"
    result_path = attempt_directory / "result.json"
    done = threading.Event()
    stopped = threading.Event()

    def parent_watch():
        # os.read avoids a daemon holding Python's buffered-stdin lock at exit.
        while os.read(sys.stdin.fileno(), 1):
            pass  # Parent never sends data: EOF means owner died.
        if done.is_set():
            return
        stopped.set()
        os.kill(os.getpid(), signal.SIGINT)
        if not done.wait(20):
            os.killpg(os.getpgrp(), signal.SIGKILL)

    threading.Thread(target=parent_watch, daemon=True).start()
    checkpoint = None
    writer = None
    session = None
    state = "failed"
    error_message = None
    try:
        atomic_json(progress, dict(phase="starting", pid=os.getpid(), updated_utc=utc_now(),
                                   progress_monotonic_ns=time.monotonic_ns(), steps=0))
        resume = store.load_checkpoint()
        checkpoint = resume["generation"]
        context = SimpleNamespace(goal=store.manifest["goal"], resume=resume,
                                  directory=attempt_directory, seed=cfg["seed"] + attempt_metadata["trial"] - 1)
        module, factory = cfg["policy"].split(":", 1)
        context.session = None
        host = None if cfg["capture"]["synthetic"] else cfg["controller_host"]
        session_context = (BridgeSession(root=attempt_directory / "sessions", socket_path=cfg["bridge_socket"],
                                         control=host is not None) if cfg.get("bridge_socket") else
                           Session(root=attempt_directory / "sessions", config=CaptureConfig(**cfg["capture"]),
                                   controller_host=host))
        with CheckpointWriter(store, attempt=attempt_directory.name) as writer, session_context as session:
            context.session = session
            frame = session.observe(timeout=20)
            frame.save_png(session.directory / "first.png")
            context.events = session.events
            policy = getattr(importlib.import_module(module), factory)(context)
            session.events("trial_started", experiment=str(store.directory),
                           seed=context.seed, restored_generation=resume["generation"], policy=cfg["policy"])
            start = time.monotonic()
            deadline = start + cfg["trial_seconds"]
            next_tick, next_checkpoint, next_progress = start, start, start
            steps = 0
            previous_step_ns = None

            def collect_checkpoint(*, wait=False):
                nonlocal checkpoint
                commit = writer.poll(wait=wait)
                if commit is not None:
                    checkpoint = commit.generation
                    session.events("checkpoint", generation=checkpoint, steps=commit.steps,
                                   persistence_ms=commit.persistence_ms)

            def submit_checkpoint():
                snapshot_started = time.monotonic_ns()
                snapshot = policy.checkpoint()
                writer.submit(snapshot, steps=steps)
                session.events("checkpoint_submitted", steps=steps,
                               snapshot_ms=(time.monotonic_ns()-snapshot_started)/1e6)

            atomic_json(progress, dict(phase="running", pid=os.getpid(), updated_utc=utc_now(),
                                       progress_monotonic_ns=time.monotonic_ns(), steps=0,
                                       session=str(session.directory)))
            while not stopped.is_set() and time.monotonic() < deadline:
                collect_checkpoint()
                frame = session.observe(after_index=frame.index if steps else None, timeout=5)
                inference_started = time.monotonic_ns()
                action = policy.step(frame)
                inference_ms = (time.monotonic_ns()-inference_started)/1e6
                if time.monotonic() >= deadline:
                    break
                if (session.pad is not None and time.monotonic_ns() -
                        (frame.capture_monotonic_ns or frame.received_monotonic_ns) > 500_000_000):
                    raise TimeoutError("policy推論後の観測が500 msより古いため入力を停止します。")
                if session.pad is not None:
                    session.pad.send(**({} if action is None else action))
                steps += 1
                step_ns = time.monotonic_ns()
                session.events("policy_step", step=steps, frame_id=frame.index,
                               inference_ms=inference_ms,
                               observation_age_ms=(step_ns-(frame.capture_monotonic_ns or
                                                           frame.received_monotonic_ns))/1e6,
                               step_interval_ms=None if previous_step_ns is None else
                               (step_ns-previous_step_ns)/1e6,
                               command_id=None if session.pad is None else session.pad.command_id)
                previous_step_ns = step_ns
                now = time.monotonic()
                if now >= next_checkpoint and not writer.pending:
                    submit_checkpoint()
                    next_checkpoint = now + cfg["checkpoint_seconds"]
                if now >= next_progress:
                    # The PNG is atomically replaced so observers never see half a file.
                    pending = session.directory / ".latest.png.tmp"
                    frame.save_png(pending)
                    pending.replace(session.directory / "latest.png")
                    atomic_json(progress, dict(phase="running", pid=os.getpid(), updated_utc=utc_now(),
                        progress_monotonic_ns=time.monotonic_ns(), steps=steps,
                        elapsed_s=now-start, frame_id=frame.index, session=str(session.directory),
                        latest_image=str(session.directory / "latest.png"), checkpoint=checkpoint,
                        checkpoint_pending=writer.pending,
                        inference_ms=inference_ms))
                    next_progress = now + 1
                next_tick = max(next_tick + 1 / cfg["hz"], time.monotonic())
                stopped.wait(max(0, min(next_tick, deadline) - time.monotonic()))
            frame.save_png(session.directory / "last.png")
            # Release input before waiting for disk work; capture remains active.
            if session.pad is not None:
                session.pad.send()
            atomic_json(progress, dict(phase="finalizing", pid=os.getpid(), updated_utc=utc_now(),
                                       progress_monotonic_ns=time.monotonic_ns(), steps=steps,
                                       session=str(session.directory), checkpoint=checkpoint,
                                       latest_image=str(session.directory / "last.png"),
                                       frame_id=frame.index, elapsed_s=time.monotonic()-start))
            collect_checkpoint(wait=True)
            submit_checkpoint()
            collect_checkpoint(wait=True)
            session.events("trial_ended", steps=steps, checkpoint=checkpoint)
        state = "completed"
    except KeyboardInterrupt:
        state = "interrupted"
    except BaseException as error:
        traceback.print_exc()
        error_message = str(error)
    finally:
        if writer is not None and writer.last_commit is not None:
            checkpoint = writer.last_commit.generation
        try:
            atomic_json(result_path, dict(status=state, error=error_message, ended_utc=utc_now(),
                                         checkpoint=checkpoint,
                                         session=None if session is None else str(session.directory)))
        finally:
            done.set()
    return 0 if state == "completed" else 1


def stop_process(process):
    """Interrupt first to finalize media; bound cleanup and kill the group last."""
    try:
        os.kill(process.pid, signal.SIGINT)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=20)
    except subprocess.TimeoutExpired:
        pass
    # Also reap the worker's FFmpeg if the worker itself died before cleanup.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=5)


def release_controller(config):
    if config.get("bridge_socket"):
        return  # The bridge releases the dead connection's lease independently.
    if config["controller_host"] is not None and not config["capture"]["synthetic"]:
        with exclusive_lock(hardware_lock_path()):
            with open_pad(config["controller_host"]) as pad:
                for _ in range(3):
                    pad.send()
                    time.sleep(.02)


def run(store, trials, allow_code_change=False):
    with exclusive_lock(store.directory / ".lock") as lock_fd:
        store.reconcile()
        cfg = store.manifest["config"]
        current = provenance(cfg["policy"])
        if current["sources"] != store.manifest["provenance"][-1]["sources"]:
            if not allow_code_change:
                raise ValueError("ソースが変更されています。変更を記録して続けるには--allow-code-changeを指定してください。")
            store.manifest["provenance"].append(current)
        (store.directory / "stop.request.json").unlink(missing_ok=True)
        store.save(status="running", owner_pid=os.getpid(), execution_id=uuid.uuid4().hex,
                   error=None, release_error=None)
        store.journal("run_started", execution_id=store.manifest["execution_id"],
                      trials=trials, provenance=current)
        process = None
        attempt = None
        try:
            for _ in range(trials):
                # A policy may be edited between subprocesses during development.
                revision = provenance(cfg["policy"])
                if revision["sources"] != store.manifest["provenance"][-1]["sources"]:
                    if not allow_code_change:
                        raise ValueError("試行間にソースが変更されました。--allow-code-changeで続行できます。")
                    store.manifest["provenance"].append(revision)
                    store.save()
                    store.journal("code_changed", provenance=revision)
                # Reserve capture, PCM, checkpoint/log headroom, and mux temporary copy.
                store.check_storage(reserve=64*1024**2 + (0 if cfg.get("bridge_socket") else
                                                        math.ceil(cfg["trial_seconds"] * 3_000_000)))
                attempt = store.new_attempt()
                store.save(active_attempt=str(attempt))
                store.journal("trial_started", attempt=attempt.name)
                with (attempt / "worker.log").open("x") as log:
                    process = subprocess.Popen(
                        [sys.executable, "-u", "-m", "mac.experiment", "_worker", str(store.directory), str(attempt)],
                        stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT,
                        start_new_session=True, pass_fds=(lock_fd,),
                    )
                    started = time.monotonic()
                    next_storage_check = started
                    while process.poll() is None:
                        if (store.directory / "stop.request.json").exists():
                            raise InterruptedError("stop command")
                        if time.monotonic() >= next_storage_check:
                            store.check_storage()
                            next_storage_check = time.monotonic() + 1
                        progress_path = attempt / "progress.json"
                        if progress_path.exists():
                            progress = read_json(progress_path)
                            limit = 150 if progress["phase"] == "finalizing" else (30 if progress["phase"] == "starting" else cfg["stall_seconds"])
                            if (time.monotonic_ns()-progress["progress_monotonic_ns"])/1e9 > limit:
                                raise TimeoutError(f"worker progress stalled: {progress['phase']}")
                        if time.monotonic()-started > cfg["trial_seconds"] + 200:
                            raise TimeoutError("trial wall-clock limit")
                        time.sleep(.25)
                    process.stdin.close()
                result = read_json(attempt / "result.json") if (attempt / "result.json").exists() else {"status":"failed", "error":"worker exited without result"}
                metadata = read_json(attempt / "attempt.json")
                metadata.update(status=result["status"], ended_utc=utc_now(), returncode=process.returncode)
                atomic_json(attempt / "attempt.json", metadata)
                if process.returncode or result["status"] != "completed":
                    raise RuntimeError(f"trial failed; see {attempt / 'worker.log'}")
                store.reconcile()
                store.save(status="running")
                store.journal("trial_completed", attempt=attempt.name,
                              completed_trials=store.manifest["completed_trials"])
                print(json.dumps(dict(event="trial_completed", directory=str(attempt),
                                      completed_trials=store.manifest["completed_trials"])), flush=True)
                process = None
            store.save(status="completed", active_attempt=None)
            store.journal("run_finished", status="completed")
        except BaseException as error:
            if process is not None:
                stop_process(process)
                if process.stdin and not process.stdin.closed:
                    process.stdin.close()
            if attempt is not None:
                metadata = read_json(attempt / "attempt.json")
                if metadata["status"] == "running":
                    metadata.update(status="interrupted", ended_utc=utc_now(), reason=str(error))
                    atomic_json(attempt / "attempt.json", metadata)
            status = ("storage_limit" if isinstance(error, StorageLimit) else
                      "stopped" if isinstance(error, (KeyboardInterrupt, InterruptedError)) else "failed")
            store.save(status=status, active_attempt=None, error=str(error))
            store.journal("run_finished", status=status, error=str(error))
            raise
        finally:
            if process is not None and process.returncode:
                try:
                    release_controller(cfg)
                except Exception as error:
                    store.save(release_error=str(error))


def status(store):
    attempts = []
    for path in store.attempts():
        value = {key: item for key, item in read_json(path).items() if key != "config"}
        value["directory"] = str(path.parent)
        if (path.parent / "progress.json").exists():
            value["progress"] = read_json(path.parent / "progress.json")
            age = (time.monotonic_ns()-value["progress"]["progress_monotonic_ns"])/1e9
            value["progress_age_s"] = age if age >= 0 else None
        attempts.append(value)
    locked = False
    try:
        with exclusive_lock(store.directory / ".lock"):
            pass
    except RuntimeError:
        locked = True
    pointer = store.directory / "latest.json"
    # Status polling does not rehash potentially large model files; restoration does.
    recorded = store.manifest["status"]
    return dict(directory=str(store.directory), goal=store.manifest["goal"],
                status="interrupted" if recorded == "running" and not locked else recorded,
                recorded_status=recorded, owner_lock_held=locked,
                completed_trials=store.manifest["completed_trials"], attempts_total=len(attempts),
                recent_attempts=attempts[-10:], used_bytes=directory_bytes(store.directory),
                max_bytes=store.manifest["config"]["max_bytes"], error=store.manifest.get("error"),
                latest_checkpoint=None if not pointer.exists() else read_json(pointer)["generation"])


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--goal", required=True)
    create.add_argument("--root", default="runs/experiments")
    create.add_argument("--policy", default="mac.policies:observe")
    create.add_argument("--trial-seconds", type=float, default=60)
    create.add_argument("--hz", type=float, default=20)
    create.add_argument("--checkpoint-seconds", type=float, default=10)
    create.add_argument("--stall-seconds", type=float, default=10)
    create.add_argument("--seed", type=int, default=0)
    create.add_argument("--max-gib", type=float, default=10)
    create.add_argument("--min-free-gib", type=float, default=2)
    create.add_argument("--synthetic", action="store_true")
    create.add_argument("--control", action="store_true")
    create.add_argument("--host", default=DEFAULT_HOST)
    create.add_argument("--bridge", help="existing local bridge socket; capture continues between workers")
    create.add_argument("--no-audio", action="store_true")
    create.add_argument("--encoder", choices=("libx264","h264_videotoolbox"), default="h264_videotoolbox")
    execute = commands.add_parser("run")
    execute.add_argument("directory")
    execute.add_argument("--trials", type=int, default=1, help="additional successful trials")
    execute.add_argument("--allow-code-change", action="store_true")
    for name in ("status", "stop"):
        sub = commands.add_parser(name)
        sub.add_argument("directory")
    internal = commands.add_parser("_worker", help=argparse.SUPPRESS)
    internal.add_argument("directory")
    internal.add_argument("attempt")
    args = parser.parse_args()
    if args.command == "_worker":
        return worker(args.directory, args.attempt)
    if args.command == "create":
        for value in (args.trial_seconds,args.hz,args.checkpoint_seconds,args.stall_seconds,args.max_gib):
            if not math.isfinite(value) or value <= 0:
                parser.error("duration/rate/storage values must be finite and positive")
        if not math.isfinite(args.min_free_gib) or args.min_free_gib < 0 or args.trial_seconds > 1800 or args.hz > 120:
            parser.error("trial <=1800 seconds, hz <=120, min-free-gib >=0")
        capture = CaptureConfig(synthetic=args.synthetic, encoder=args.encoder, fragmented=True,
                                audio_device=None if args.no_audio else "UGREEN 15389")
        if args.bridge:
            if args.synthetic or args.no_audio or args.encoder != "h264_videotoolbox":
                parser.error("--bridge uses the bridge's capture configuration; omit capture options")
            with BridgeClient(args.bridge) as client:
                bridge = client.status()
            capture = CaptureConfig(**bridge["capture"])
            if args.control and not bridge["controller_enabled"]:
                parser.error("the bridge controller is disabled")
        config = dict(capture=asdict(capture), policy=args.policy,
                      controller_host=args.host if args.control and not args.synthetic else None,
                      bridge_socket=None if not args.bridge else str(Path(args.bridge).absolute()),
                      trial_seconds=args.trial_seconds,hz=args.hz,checkpoint_seconds=args.checkpoint_seconds,
                      stall_seconds=args.stall_seconds,seed=args.seed,
                      max_bytes=int(args.max_gib*1024**3),min_free_bytes=int(args.min_free_gib*1024**3))
        root = recording_root(args.root, synthetic=capture.synthetic)
        store = ExperimentStore.create(root,goal=args.goal,config=config,provenance=provenance(args.policy))
        print(store.directory,flush=True)
    elif args.command == "run":
        if args.trials < 1:
            parser.error("--trials must be positive")
        try:
            run(ExperimentStore(args.directory),args.trials,args.allow_code_change)
        except (KeyboardInterrupt, InterruptedError) as error:
            print(json.dumps(dict(event="stopped", reason=str(error))),flush=True)
            return 130 if isinstance(error,KeyboardInterrupt) else 0
        except (StorageLimit, RuntimeError, ValueError, OSError) as error:
            print(json.dumps(dict(event="error", error=str(error)),ensure_ascii=False),file=sys.stderr,flush=True)
            return 2
    elif args.command == "status":
        print(json.dumps(status(ExperimentStore(args.directory)),ensure_ascii=False,indent=2,default=str))
    elif args.command == "stop":
        store = ExperimentStore(args.directory)
        atomic_json(store.directory / "stop.request.json",dict(created_utc=utc_now()))
        print("Stop requested:",store.directory)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""DualSense or custom driver → one local capture bridge. Default is read-only."""
import argparse
from collections import deque
from contextlib import contextmanager
import json
import os
from queue import Queue, Empty
import subprocess
import threading
import time

from .bridge_client import BridgeClient

BUTTONS = {"face_right":"A", "face_bottom":"B", "face_top":"X", "face_left":"Y",
           "left_shoulder":"L", "right_shoulder":"R", "left_trigger":"ZL", "right_trigger":"ZR",
           "left_stick":"LSTICK", "right_stick":"RSTICK", "plus":"PLUS", "minus":"MINUS"}
AXES = dict(lx="left_x", ly="left_y", rx="right_x", ry="right_y")


def axis(v):
    if type(v) not in (int,float) or not -1 <= v <= 1:
        raise ValueError("invalid stick reading")
    return 128 if abs(v) <= .03 else 128 + round(v*(128 if v<0 else 127))


def controls(sample):
    if any(type(sample[k]) is not bool for k in BUTTONS):
        raise ValueError("invalid button")
    hat = sample["hat"]
    if type(hat) is not int or not 0 <= hat <= 8:
        raise ValueError("invalid D-pad")
    return dict(buttons=[name for k,name in BUTTONS.items() if sample[k]], hat=hat,
                **{k:axis(sample[key]) for k,key in AXES.items()})


def neutral(state):
    return not state["buttons"] and state["hat"]==8 and all(state[k]==128 for k in AXES)


@contextmanager
def gamepad(name):
    """Stop on disconnect or stale input. Keep button transitions between observations."""
    proc = subprocess.Popen(["runs/gamepad", "read", name], stdout=subprocess.PIPE)
    samples = Queue(maxsize=128)
    stopped = threading.Event()
    def poll():
        try:
            for line in proc.stdout:
                sample = json.loads(line)
                if sample["kind"] == "ready":
                    continue
                if sample["kind"] != "sample" or samples.full():
                    break
                samples.put_nowait((time.monotonic(), sample))
        finally:
            stopped.set()
    thread = threading.Thread(target=poll, daemon=True)
    thread.start()
    pending = deque()
    latest = digital = None
    armed = False
    since = None

    def read():
        nonlocal latest, digital, armed, since
        while True:
            try:
                stamp, sample = samples.get(timeout=1.5 if latest is None else 0.)
            except Empty:
                break
            state = controls(sample)
            latest = stamp, sample, state
            change = (state["buttons"],state["hat"])
            if not armed:
                if neutral(state):
                    if since is None:
                        since = stamp
                    armed = stamp - since >= .5
                else:
                    since = None
            elif digital != change:
                pending.append(latest)
            digital = change
        if stopped.is_set() or proc.poll() is not None:
            raise RuntimeError("controller disconnected or stopped by operator")
        if latest is None or time.monotonic()-latest[0] > .15:
            raise RuntimeError("no recent controller sample")
        if not armed:
            return None, None
        stamp, sample, state = pending.popleft() if pending else latest
        if time.monotonic() - stamp > .15 or not 0 <= time.monotonic_ns()-sample["sample_ns"] <= 150_000_000:
            raise RuntimeError("controller queue backed up")
        return state, sample["sample_ns"]

    try:
        # Let the Swift reader initialize before requesting an actionable frame.
        deadline = time.monotonic() + 5
        while samples.empty() and not stopped.is_set() and time.monotonic() < deadline:
            time.sleep(.015)
        yield read
    finally:
        if proc.poll() is None:
            proc.terminate()
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        thread.join(timeout=1)
        proc.stdout.close()


def drive(frame):
    """Replace this function with a local policy. Neutral by default."""
    # frame.rgb is packed RGB bytes, dimensions frame.width × frame.height.
    return dict(lx=128, ly=128, buttons=[])


def loop(client, args, read_pad=None):
    status = client.status()
    print("Recording:", status["directory"], flush=True)
    if args.send and not status["controller_enabled"]:
        raise ValueError("start the bridge with a controller to use --send")
    until = time.monotonic() + args.seconds
    tick = time.monotonic()
    index = None
    count = 0
    last = 0.
    try:
        while time.monotonic() < until:
            frame = client.observe(after_index=index, timeout=.5)
            index = frame.index
            state, stamp = read_pad() if read_pad else (drive(frame),None)
            if state is None:
                continue
            now = time.monotonic()
            if args.send:
                capture = frame.capture_monotonic_ns or frame.received_monotonic_ns
                if not 0 <= time.monotonic_ns()-capture <= 200_000_000 or now >= until:
                    raise RuntimeError("expired observation or time limit")
                client.acquire()
                client.send(**state)
                if stamp is not None:
                    client.note("gamepad_sample", sample_ns=stamp, command=client.command_id, frame=index)
            if now-last >= 1:
                print(index, state, "sent" if args.send else "preview", flush=True)
                last = now
            count += 1
            if not read_pad:
                tick = max(tick+.05,time.monotonic())
                time.sleep(max(0,tick-time.monotonic()))
    finally:
        if args.send:
            client.release()
    if not count:
        raise RuntimeError("no samples. Check the pad and release all controls at startup")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--socket", default=f"/tmp/switch2ai-{os.getuid()}.sock")
    ap.add_argument("--seconds", type=float, default=10)
    ap.add_argument("--dual", metavar="GAMEPAD_NAME")
    ap.add_argument("--send", action="store_true", help="send physical inputs")
    args=ap.parse_args()
    if not 0 < args.seconds <= 3600:
        ap.error("expected 0 < seconds <= 3600")
    with BridgeClient(args.socket) as client:
        if args.dual:
            with gamepad(args.dual) as read:
                loop(client, args, read)
        else:
            loop(client,args)


if __name__=="__main__":
    main()

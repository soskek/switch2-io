"""Private subprocess entry point. stdin EOF stops capture, including parent loss."""

from dataclasses import asdict
import json
from pathlib import Path
import select
import struct
import sys
import threading

from .audio import NativeAudio


def main():
    config = json.loads(sys.stdin.buffer.readline())
    config["path"] = Path(config["path"])
    output = sys.stdout.buffer
    lock = threading.Lock()

    def send(kind, payload=b"", **fields):
        header = json.dumps(dict(kind=kind, payload_bytes=len(payload), **fields)).encode()
        with lock:
            output.write(struct.pack("!I",len(header))+header+payload)
            output.flush()

    audio = NativeAudio(**config, publish=lambda block: publish(block),
                        events=lambda event, **fields:send("event",event=event,fields=fields))

    def stats():
        return {name:getattr(audio,name) for name in (
            "samples", "gaps", "status_errors", "actual_latency", "first_capture_ns",
            "callback_frames_min", "callback_frames_max", "max_write_duration_ns",
            "slowest_write_block", "max_finalize_duration_ns", "slowest_finalize_segment",
            "published_samples", "pending_write_blocks")}

    def publish(block):
        fields = {name:value for name,value in asdict(block).items() if name!="pcm_s16le"}
        send("block", payload=block.pcm_s16le, block=fields, stats=stats())

    error = None
    wav_at_error = None
    try:
        audio.start()
        send("ready",stats=stats(),startup_clock=audio.startup_clock)
        while not select.select([sys.stdin.buffer],[],[],.05)[0]:
            audio.check()
    except Exception as exception:
        error = str(exception)
        wav_at_error = audio.wav_io_diagnostics()
    finally:
        try:
            audio.close()
        except Exception as exception:
            error = str(exception) if error is None else error+"; "+str(exception)
        try:
            send("finished",stats=stats(),error=error,startup_clock=audio.startup_clock,
                 wav_io=audio.wav_io_diagnostics(), wav_io_at_error=wav_at_error)
        except (OSError, ValueError):
            pass  # Parent is gone; the native stream and writer are already closed.
    return 1 if error else 0


if __name__ == "__main__":
    raise SystemExit(main())

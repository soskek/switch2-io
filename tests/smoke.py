"""End-to-end without a console, microphone, camera or serial device."""
import json
from pathlib import Path
import subprocess
import sys
import time
from tempfile import TemporaryDirectory


def check():
    with TemporaryDirectory(dir="/tmp") as temp:
        addr=str(Path(temp)/"test.sock")
        bridge=[sys.executable,"-m","mac.bridge","--socket",addr]
        server=subprocess.Popen([*bridge,"--synthetic","--no-audio","--encoder","libx264",
                                 "--root",temp+"/captures","--seconds","30","--segment-seconds","5"])
        try:
            deadline=time.monotonic()+15
            while not Path(addr).exists():
                if server.poll() is not None or time.monotonic()>deadline:
                    raise RuntimeError("test bridge failed to start")
                time.sleep(.1)
            status=json.loads(subprocess.check_output([*bridge,"--status"]))
            assert status["capture"]["synthetic"] and not status["controller_enabled"]
            subprocess.run([sys.executable,"-m","mac.play","--socket",addr,"--seconds","3"],check=True)
        finally:
            if server.poll() is None and Path(addr).exists():
                subprocess.run([*bridge,"--stop"],check=True)
            if server.wait(timeout=35):
                raise RuntimeError("bridge shutdown failed")
        result=subprocess.run([sys.executable,"-m","mac.verify_recording",status["directory"]],capture_output=True,text=True)
        if result.returncode:
            raise RuntimeError(result.stdout+result.stderr)
        print("Synthetic recording verified. No controller opened.")


if __name__=="__main__":
    check()

"""Temporary idle-system-sleep assertion, scoped to this process on macOS."""

from contextlib import contextmanager
import os
import platform
import subprocess


@contextmanager
def keep_awake(*, enabled=True, events=None):
    if not enabled or platform.system() != "Darwin":
        yield False
        return
    process=subprocess.Popen(["/usr/bin/caffeinate","-i","-w",str(os.getpid())],
                             stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    try:
        if process.poll() is not None:
            raise RuntimeError("macOSの一時スリープ抑止を開始できません。")
        if events:
            events("idle_sleep_inhibition",status="started",pid=process.pid,
                   display_kept_awake=False,persistent_settings_changed=False)
        yield True
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill();process.wait(timeout=2)

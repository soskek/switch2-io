"""POSIX UART controller for the Debug Probe using the Python standard library.

Use through open_pad('uart:/dev/cu.usbmodem...'). The port is explicit and
exclusive; probes do not establish/reset the input session. No auto discovery
or automatic replay/retry of button states is performed.
"""

import errno
from contextlib import contextmanager
import fcntl
import math
import os
from pathlib import Path
import secrets
import select
import stat
import termios
import threading
import time

from pico.uart_protocol import ACK, HELLO, OK, PROBE, STATE, NEUTRAL, Parser, encode
from .pico_pad import PicoPad, pack_report


class UARTPad(PicoPad):
    transport = "uart"
    delivery = "not_sent"

    def __init__(self, path, *, timeout=.1, events=None):
        if not math.isfinite(timeout) or not .001 <= timeout <= 5:
            raise ValueError("UART timeout must be between .001 and 5 seconds")
        path = str(Path(path).absolute())
        if not path.startswith("/dev/"):
            raise ValueError("UART requires an explicit /dev/ serial device")
        self.path, self.timeout = path,timeout
        self.events = events or (lambda *args,**fields:None)
        self.command_id = 0
        self.sequence = 0
        self.session = secrets.randbits(32)
        self.parser = Parser()
        self.ready = False
        self.failed = False
        self.receipt = None
        self.lock = threading.RLock()
        self.fd = None
        self._attributes = None
        self._exclusive = False
        try:
            with self._startup_phase("open_device"):
                self.fd = os.open(path,os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
            with self._startup_phase("lock_device"):
                if not stat.S_ISCHR(os.fstat(self.fd).st_mode):
                    raise ValueError("UART target is not a character device")
                fcntl.flock(self.fd,fcntl.LOCK_EX | fcntl.LOCK_NB)
                if hasattr(termios,"TIOCEXCL"):
                    fcntl.ioctl(self.fd,termios.TIOCEXCL)
                    self._exclusive = True
            with self._startup_phase("read_attributes"):
                self._attributes = termios.tcgetattr(self.fd)
                attributes = termios.tcgetattr(self.fd)
            with self._startup_phase("set_attributes"):
                attributes[0] = attributes[1] = attributes[3] = 0
                attributes[2] = termios.CLOCAL | termios.CREAD | termios.CS8
                attributes[4] = attributes[5] = termios.B115200
                attributes[6][termios.VMIN] = 0
                attributes[6][termios.VTIME] = 0
                termios.tcsetattr(self.fd,termios.TCSANOW,attributes)
            with self._startup_phase("flush_device"):
                termios.tcflush(self.fd,termios.TCIOFLUSH)
        except BaseException:
            self.close()
            raise

    @contextmanager
    def _startup_phase(self, phase):
        started = time.monotonic_ns()
        self.events("serial_startup",phase=phase,status="started")
        try:
            yield
        except BaseException as error:
            try:
                self.events("serial_startup",phase=phase,status="failed",error=type(error).__name__,
                            duration_ns=time.monotonic_ns()-started)
            except Exception as log_error:
                error.add_note(f"serial startup log failed: {log_error}")
            raise
        else:
            self.events("serial_startup",phase=phase,status="completed",
                        duration_ns=time.monotonic_ns()-started)

    def close(self):
        if self.fd is not None:
            try:
                if self._attributes is not None:
                    try:
                        termios.tcsetattr(self.fd,termios.TCSANOW,self._attributes)
                    except OSError:
                        pass
                if self._exclusive and hasattr(termios,"TIOCNXCL"):
                    try:
                        fcntl.ioctl(self.fd,termios.TIOCNXCL)
                    except OSError:
                        pass
            finally:
                os.close(self.fd)
                self.fd = None

    def __exit__(self,*args):
        self.close()

    def _write(self, data, deadline):
        view = memoryview(data)
        while view:
            remaining = deadline-time.monotonic()
            if remaining <= 0 or not select.select([], [self.fd], [], max(0,remaining))[1]:
                raise TimeoutError("UART write timed out")
            try:
                count = os.write(self.fd,view)
            except BlockingIOError:
                continue
            if count <= 0:
                raise OSError(errno.EIO,"UART disconnected")
            view = view[count:]

    def _exchange(self, kind, sequence, payload=b""):
        started = time.monotonic_ns()
        deadline = time.monotonic()+self.timeout
        self._write(encode(kind,self.session,sequence,payload),deadline)
        while True:
            remaining = deadline-time.monotonic()
            if remaining <= 0 or not select.select([self.fd],[],[],max(0,remaining))[0]:
                raise TimeoutError("UART acknowledgement timed out; no action was retried")
            try:
                data = os.read(self.fd,256)
            except BlockingIOError:
                continue
            if not data:
                raise OSError(errno.EIO,"UART disconnected")
            for reply_kind,session,seq,body in self.parser.feed(data):
                if (reply_kind,session,seq) == (kind | ACK,self.session,sequence):
                    if kind == PROBE:
                        if len(body) != 9 or body[:8] != payload or body[8] not in (0,1):
                            continue
                    elif len(body) != 2 or body[1] not in (0,1):
                        continue
                    return body,(time.monotonic_ns()-started)/1e6

    def probe(self):
        with self.lock:
            nonce = secrets.token_bytes(8)
            sequence = secrets.randbits(32)
            started = time.monotonic_ns()
            try:
                body,rtt = self._exchange(PROBE,sequence,nonce)
                self.receipt = dict(usb_ready=bool(body[-1]),input_delivery_tested=False)
                self.events("serial_probe",success=True,nonce=nonce.hex(),rtt_ms=rtt,
                            send_monotonic_ns=started,usb_ready=bool(body[-1]))
                return rtt
            except OSError as error:
                self.events("serial_probe",success=False,nonce=nonce.hex(),error=type(error).__name__)
                raise

    def ping(self):
        return "pong UART " + self.path + " " + str(round(self.probe(),3)) + " ms"

    def _neutral_after_failure(self):
        self.sequence = (self.sequence+1) & 0xffffffff
        try:
            self._write(encode(STATE,self.session,self.sequence,NEUTRAL),time.monotonic()+.02)
            self.events("serial_emergency_neutral",delivery="unacknowledged",sequence=self.sequence)
            return True
        except OSError as error:
            self.events("serial_emergency_neutral",delivery="failed",error=type(error).__name__)
            return False

    def send(self, *, buttons=(),hat=8,lx=128,ly=128,rx=128,ry=128):
        buttons = tuple(buttons)
        report = pack_report(buttons=buttons,hat=hat,lx=lx,ly=ly,rx=rx,ry=ry)
        with self.lock:
            self.command_id += 1
            started = time.monotonic_ns()
            fields = dict(command_id=self.command_id,send_monotonic_ns=started,report_hex=report.hex(),
                          state=dict(buttons=list(buttons),hat=hat,lx=lx,ly=ly,rx=rx,ry=ry),transport="uart")
            if self.failed:
                self.receipt = None
                if report != NEUTRAL:
                    self.events("controller_send",success=False,delivery="not_sent",error="reconnect_required",**fields)
                    raise OSError(errno.EIO,"UART session failed; reconnect before new input")
                success = self._neutral_after_failure()
                self.delivery = "unacknowledged"
                self.events("controller_send",success=success,delivery=self.delivery,receipt=None,**fields)
                if not success:
                    raise OSError(errno.EIO,"emergency UART neutral could not be written")
                return
            try:
                if not self.ready:
                    body,_ = self._exchange(HELLO,0)
                    if body[0] != OK:
                        raise OSError(errno.EPROTO,"UART handshake rejected")
                    self.ready = True
                self.sequence = (self.sequence+1) & 0xffffffff
                body,rtt = self._exchange(STATE,self.sequence,report)
                self.receipt = dict(result=body[0],usb_ready=bool(body[1]),sequence=self.sequence,rtt_ms=rtt,
                                    switch_delivery_verified=False)
                # USB loss clears the Pico's state but does not acknowledge a release.
                accepted = body[0] == OK and bool(body[1])
                self.delivery = "pico_accepted_not_switch_delivery" if accepted else "pico_rejected"
                self.events("controller_send",success=accepted,delivery=self.delivery,receipt=self.receipt,**fields)
                if not accepted:
                    raise OSError(errno.EIO, f"Pico rejected UART input: result={body[0]}, usb_ready={bool(body[1])}")
            except OSError as error:
                self.failed = True
                self.receipt = None
                self.delivery = "failed_or_unacknowledged"
                self.events("controller_transport_failure",error=type(error).__name__,**fields)
                self._neutral_after_failure()
                raise

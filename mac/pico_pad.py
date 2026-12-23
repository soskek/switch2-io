"""Send Switch gamepad input from a Mac using only Python's standard library."""

import argparse
import math
import secrets
import socket
import struct
import time


DEFAULT_HOST = "switch2-pico.local"
PORT = 5555
CENTER = 128
BUTTON_BITS = {
    "Y": 0, "B": 1, "A": 2, "X": 3,
    "L": 4, "R": 5, "ZL": 6, "ZR": 7,
    "MINUS": 8, "PLUS": 9, "LSTICK": 10, "RSTICK": 11,
    "HOME": 12, "CAPTURE": 13,
}


def pack_report(*, buttons=(), hat=8, lx=CENTER, ly=CENTER, rx=CENTER, ry=CENTER):
    mask = 0
    for button in buttons:
        mask |= 1 << BUTTON_BITS[button]
    if not 0 <= hat <= 8:
        raise ValueError("hat must be in 0..8")
    return struct.pack("<H6B",mask,hat,lx,ly,rx,ry,0)


def open_pad(host=DEFAULT_HOST, **kwargs):
    """Open the explicitly selected UDP host or uart:/dev/... transport."""
    if host.startswith("uart:"):
        from .uart_pad import UARTPad
        return UARTPad(host[5:],**kwargs)
    return PicoPad(host,**kwargs)


class PicoPad:
    transport = "udp"
    delivery = "unacknowledged"
    receipt = None
    def __init__(self, host=DEFAULT_HOST, *, timeout=2.0, events=None):
        ip_address = socket.gethostbyname(host)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.settimeout(timeout)
        self.address = (ip_address, PORT)
        self.events = events or (lambda *args, **kwargs: None)
        self.command_id = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.socket.close()

    def ping(self):
        self.socket.sendto(b"ping", self.address)
        response, sender = self.socket.recvfrom(64)
        if sender != self.address or not response.startswith(b"pong "):
            raise RuntimeError("Unexpected response to ping")
        return response.decode("ascii")

    def probe(self):
        """Return nonce-correlated UDP RTT in ms; this is not game input latency.

        Requires the updated firmware. Its 12-byte request is safely ignored by
        older firmware, rather than being interpreted as an 8-byte gamepad state.
        """
        nonce = secrets.token_bytes(8)
        timeout = self.socket.gettimeout()
        start = time.monotonic_ns()
        deadline = time.monotonic() + timeout
        try:
            self.socket.sendto(b"ping" + nonce, self.address)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Pico probe timed out")
                self.socket.settimeout(remaining)
                response, sender = self.socket.recvfrom(64)
                if sender == self.address and response == b"pong" + nonce:
                    elapsed = (time.monotonic_ns() - start) / 1_000_000
                    self.events("udp_probe", nonce=nonce.hex(), rtt_ms=elapsed,
                                send_monotonic_ns=start, success=True)
                    return elapsed
        except OSError as error:
            self.events("udp_probe", nonce=nonce.hex(), send_monotonic_ns=start,
                        success=False, error=type(error).__name__)
            raise
        finally:
            self.socket.settimeout(timeout)

    def send(self, *, buttons=(), hat=8, lx=CENTER, ly=CENTER, rx=CENTER, ry=CENTER):
        """Send the full controller state. Hat 8 is neutral."""
        buttons = tuple(buttons)
        report = pack_report(buttons=buttons,hat=hat,lx=lx,ly=ly,rx=rx,ry=ry)
        self.command_id += 1
        started = time.monotonic_ns()
        try:
            self.socket.sendto(report, self.address)
        except OSError as error:
            self.events("controller_send", command_id=self.command_id,
                        send_monotonic_ns=started, success=False,
                        report_hex=report.hex(), error=type(error).__name__)
            raise
        self.events("controller_send", command_id=self.command_id,
                    send_monotonic_ns=started, success=True,
                    delivery="unacknowledged", report_hex=report.hex(),
                    state={"buttons": list(buttons), "hat": hat,
                           "lx": lx, "ly": ly, "rx": rx, "ry": ry})

    def hold(self, seconds, **state):
        """Hold a state, then release it even when interrupted."""
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("seconds must be finite and positive")
        end = time.monotonic() + seconds
        try:
            while True:
                self.send(**state)
                remaining = end - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(0.05, remaining))
        finally:
            for index in range(3):
                if index:
                    time.sleep(0.02)
                self.send()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST, help="Pico hostname, IPv4, or uart:/dev/cu.usbmodem...")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ping", help="check the connection to the Pico")

    press = commands.add_parser("press", help="press one or more buttons together")
    press.add_argument("buttons", nargs="+", type=str.upper, choices=BUTTON_BITS)
    press.add_argument("--seconds", type=float, default=0.3)

    stick = commands.add_parser("stick", help="move the left stick horizontally")
    stick.add_argument("lx", type=int, help="0 left, 128 center, 255 right")
    stick.add_argument("--seconds", type=float, default=0.3)
    stick.add_argument("--button", action="append", type=str.upper, choices=BUTTON_BITS, default=[])

    args = parser.parse_args()
    if args.command == "stick" and not 0 <= args.lx <= 255:
        parser.error("lx must be in 0..255")
    if args.command != "ping" and (not math.isfinite(args.seconds) or args.seconds <= 0):
        parser.error("--seconds must be finite and positive")

    if args.host.startswith("uart:") and not __package__:
        parser.error("UARTでは python3 -m mac.pico_pad --host uart:/dev/... を使ってください")
    with open_pad(args.host) as pad:
        if args.command == "ping":
            print(pad.ping())
        elif args.command == "press":
            pad.hold(args.seconds, buttons=args.buttons)
        else:
            pad.hold(args.seconds, buttons=args.button, lx=args.lx)


if __name__ == "__main__":
    main()

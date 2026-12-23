"""Bounded SLIP/CRC16 packets shared by CircuitPython and host tests.

No hardware/import side effects. Receipt means Pico acceptance, not USB delivery.
UART mode is opt-in; this protocol is separate from the legacy UDP reports.
"""

HELLO = 1
STATE = 2
PROBE = 3
ACK = 0x80
OK = 0
USB_UNAVAILABLE = 1
WRONG_SESSION = 2
STALE_SEQUENCE = 3
BAD_PAYLOAD = 4
NEUTRAL = b"\x00\x00\x08\x80\x80\x80\x80\x00"
MAX_ENCODED = 64


def crc16(data):
    crc = 0xffff
    for value in data:
        crc ^= value << 8
        for _ in range(8):
            crc = ((crc << 1) ^ (0x1021 if crc & 0x8000 else 0)) & 0xffff
    return crc


def _u32(value):
    return bytes((value & 255, value >> 8 & 255, value >> 16 & 255, value >> 24 & 255))


def _read_u32(data, offset):
    return sum(data[offset+i] << (8*i) for i in range(4))


def encode(kind, session, sequence, payload=b""):
    if not 0 <= kind <= 255 or not 0 <= session <= 0xffffffff or not 0 <= sequence <= 0xffffffff or len(payload) > 12:
        raise ValueError("invalid UART message")
    raw = b"S2\x01" + bytes((kind,)) + _u32(session) + _u32(sequence) + payload
    crc = crc16(raw)
    raw += bytes((crc & 255, crc >> 8))
    framed = bytearray(b"\xc0")
    for value in raw:
        if value == 0xc0:
            framed.extend(b"\xdb\xdc")
        elif value == 0xdb:
            framed.extend(b"\xdb\xdd")
        else:
            framed.append(value)
    framed.append(0xc0)
    return bytes(framed)


def decode(encoded):
    raw = bytearray()
    escape = False
    for value in encoded:
        if escape:
            if value not in (0xdc,0xdd):
                raise ValueError("invalid SLIP escape")
            raw.append(0xc0 if value == 0xdc else 0xdb)
            escape = False
        elif value == 0xdb:
            escape = True
        else:
            raw.append(value)
    if escape or not 14 <= len(raw) <= 26 or raw[:3] != b"S2\x01":
        raise ValueError("invalid UART packet")
    if crc16(raw[:-2]) != raw[-2] | raw[-1] << 8:
        raise ValueError("UART CRC mismatch")
    return raw[3], _read_u32(raw,4), _read_u32(raw,8), bytes(raw[12:-2])


class Parser:
    def __init__(self):
        self.buffer = bytearray()
        self.dropping = False
        self.errors = 0

    def feed(self, data):
        messages = []
        for value in data:
            if value == 0xc0:
                if self.buffer and not self.dropping:
                    try:
                        messages.append(decode(self.buffer))
                    except ValueError:
                        self.errors += 1
                self.buffer = bytearray()
                self.dropping = False
            elif not self.dropping:
                self.buffer.append(value)
                if len(self.buffer) > MAX_ENCODED:
                    self.buffer = bytearray()
                    self.dropping = True
                    self.errors += 1
        return messages


def valid_report(report):
    return len(report) == 8 and report[1] & 0xc0 == 0 and report[2] <= 8 and report[7] == 0


class ControllerProtocol:
    """One UART owner; duplicates/stale packets never extend an input lease."""
    def __init__(self, timeout=1.0):
        self.timeout = timeout
        self.session = None
        self.sequence = 0
        self.report = NEUTRAL
        self.expires = 0

    def tick(self, now, usb_ready):
        if not usb_ready or now >= self.expires:
            self.report = NEUTRAL
            self.expires = 0
        return self.report

    def receive(self, message, now, usb_ready):
        self.tick(now,usb_ready)
        kind, session, sequence, payload = message
        if kind == PROBE:
            if len(payload) != 8:
                return None
            return encode(PROBE | ACK,session,sequence,payload+bytes((int(usb_ready),)))
        result = OK
        if kind == HELLO:
            if payload or sequence != 0:
                result = BAD_PAYLOAD
            elif session != self.session:
                self.session, self.sequence = session,0
                self.report, self.expires = NEUTRAL,0
        elif kind == STATE:
            if not valid_report(payload):
                result = BAD_PAYLOAD
            elif session != self.session:
                result = WRONG_SESSION
            else:
                delta = (sequence-self.sequence) & 0xffffffff
                if delta == 0 or delta >= 0x80000000:
                    result = STALE_SEQUENCE
                else:
                    # Consume this sequence even when USB is unavailable, so a
                    # delayed duplicate cannot become active after USB resumes.
                    self.sequence = sequence
                    if usb_ready:
                        self.report, self.expires = payload,now+self.timeout
                    else:
                        result = USB_UNAVAILABLE
        else:
            return None
        return encode(kind | ACK,session,sequence,bytes((result,int(usb_ready))))

"""CircuitPython USB controller for a three-wire UART link."""
import os
import time
import board
import busio
import digitalio
import supervisor
import usb_hid

EDIT_MARKER = "/.edit-on-replug"
NEUTRAL = b"\x00\x00\x08\x80\x80\x80\x80\x00"
REPORT_INTERVAL = 0.008
INPUT_TIMEOUT = 1.0
PHASE = "startup"


def send_report(gamepad, report):
    global PHASE
    # CP 10.3.1's HID call can wait 2 s before attempting remote wakeup.
    # runtime.usb_connected uses tud_ready(): false while USB is suspended.
    # Keep servicing UART instead; this controller cannot promise wakeup.
    if not supervisor.runtime.usb_connected:
        return
    PHASE = "usb-report"
    try:
        gamepad.send_report(report)
    except OSError:
        # CircuitPython can report USB busy or USB error during enumeration.
        # Each update carries the whole state, so the next tick can resend it.
        pass


def serve_uart(gamepad, uart, led):
    from uart_protocol import Parser, ControllerProtocol
    global PHASE
    parser = Parser()
    link = ControllerProtocol(INPUT_TIMEOUT)
    pending = b""
    next_report = 0.0
    while True:
        now = time.monotonic()
        usb_ready = supervisor.runtime.usb_connected
        link.tick(now,usb_ready)
        PHASE = "uart-receive"
        if uart.in_waiting:
            data = uart.read(min(64,uart.in_waiting))
            if data:
                for message in parser.feed(data):
                    reply = link.receive(message,time.monotonic(),supervisor.runtime.usb_connected)
                    if reply is not None and len(pending)+len(reply) <= 128:
                        pending += reply
        if pending:
            PHASE = "uart-reply"
            sent = uart.write(pending[:32])
            if sent:
                pending = pending[sent:]
        if now >= next_report:
            send_report(gamepad,link.tick(time.monotonic(),supervisor.runtime.usb_connected))
            next_report = now+REPORT_INTERVAL
        PHASE = "idle"
        led.value = int(now*2) % 2 == 0
        time.sleep(.002)


def main():
    global PHASE
    PHASE = "hid-discovery"
    # CircuitPython's next() does not accept CPython's default argument.
    gamepad = None
    for device in usb_hid.devices:
        if (device.usage_page, device.usage) == (0x01, 0x05):
            gamepad = device
            break
    if gamepad is None:
        return

    edit_deadline = time.monotonic() + 4
    while time.monotonic() < edit_deadline:
        send_report(gamepad, NEUTRAL)
        time.sleep(REPORT_INTERVAL)
    PHASE = "edit-marker"
    if EDIT_MARKER[1:] in os.listdir("/"):
        os.remove(EDIT_MARKER)
        os.sync()

    if os.getenv("PICO_TRANSPORT") != "uart":
        raise ValueError("Set PICO_TRANSPORT to uart in settings.toml")
    with digitalio.DigitalInOut(board.LED) as led:
        led.switch_to_output(value=True)
        try:
            with busio.UART(board.GP0, board.GP1, baudrate=115200, bits=8, parity=None,
                            stop=1, timeout=0, receiver_buffer_size=256) as uart:
                serve_uart(gamepad, uart, led)
        finally:
            led.value = False


main()

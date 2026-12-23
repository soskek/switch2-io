"""Select a USB gamepad or the editable CIRCUITPY drive at power-on."""

import os

import storage
import supervisor
import usb_cdc
import usb_hid
import usb_midi


EDIT_MARKER = "/.edit-on-replug"

# Switch-compatible USB report: buttons, hat, four axes, vendor byte.
GAMEPAD_DESCRIPTOR = (
    b"\x05\x01\x09\x05\xa1\x01"
    b"\x15\x00\x25\x01\x35\x00\x45\x01\x75\x01\x95\x10"
    b"\x05\x09\x19\x01\x29\x10\x81\x02"
    b"\x05\x01\x25\x07\x46\x3b\x01\x75\x04\x95\x01"
    b"\x65\x14\x09\x39\x81\x42\x65\x00\x95\x01\x81\x01"
    b"\x26\xff\x00\x46\xff\x00\x09\x30\x09\x31\x09\x32\x09\x35"
    b"\x75\x08\x95\x04\x81\x02"
    b"\x06\x00\xff\x09\x20\x95\x01\x81\x02"
    b"\x0a\x21\x26\x95\x08\x91\x02\xc0"
)


def configure_usb():
    files = os.listdir("/")
    if EDIT_MARKER[1:] in files:
        storage.remount("/", readonly=False)
        os.remove(EDIT_MARKER)
        os.sync()
        storage.remount("/", readonly=True)
        return

    if "code.py" not in files or "settings.toml" not in files:
        return

    storage.remount("/", readonly=False)
    with open(EDIT_MARKER, "w") as marker:
        marker.write("edit after quick replug\n")
    os.sync()

    storage.disable_usb_drive()
    usb_cdc.disable()
    usb_midi.disable()
    supervisor.set_usb_identification(
        "HORI CO.,LTD.", "POKKEN CONTROLLER", 0x0F0D, 0x0092
    )
    gamepad = usb_hid.Device(
        report_descriptor=GAMEPAD_DESCRIPTOR,
        usage_page=0x01,
        usage=0x05,
        report_ids=(0,),
        in_report_lengths=(8,),
        out_report_lengths=(8,),
    )
    usb_hid.enable((gamepad,))


configure_usb()

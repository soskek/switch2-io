"""Real POSIX pseudo-terminals; no Debug Probe or USB gamepad is simulated as real."""

import json
import os
from pathlib import Path
import pty
import select
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mac.pico_pad import open_pad
from mac.uart_pad import UARTPad
from mac.bridge import BridgeState
from mac.capture import CaptureConfig, Frame
from mac.session import Session
from pico.uart_protocol import ACK, PROBE, STATE, ControllerProtocol, NEUTRAL, Parser


class SerialEndpoint:
    def __init__(self,master):
        self.master=master
        self.link=ControllerProtocol()
        self.parser=Parser()
        self.usb=True
        self.drop_state_ack=False
        self.messages=[]
        self.error=None
        self.stop=threading.Event()
        self.thread=threading.Thread(target=self.run,daemon=True)
        self.thread.start()

    def run(self):
        try:
            while not self.stop.is_set():
                self.link.tick(time.monotonic(),self.usb)
                if not select.select([self.master],[],[],.005)[0]:
                    continue
                for message in self.parser.feed(os.read(self.master,256)):
                    self.messages.append(message)
                    reply=self.link.receive(message,time.monotonic(),self.usb)
                    if reply and not (message[0]==STATE and self.drop_state_ack):
                        # Deliberately split escapes/header/payload across reads.
                        for byte in reply:
                            os.write(self.master,bytes((byte,)))
        except BaseException as error:
            self.error=error

    def close(self):
        self.stop.set();self.thread.join(timeout=1)
        if self.error:
            raise self.error


class UARTPadTests(unittest.TestCase):
    def test_bridge_returns_uart_receipt_and_disconnect_releases_the_input(self):
        pad,endpoint,events,_=self.connection()
        def observe(*args):
            return Frame(1,0,time.monotonic_ns(),640,360,bytes([100])*(640*360*3))
        session=SimpleNamespace(pad=pad,config=CaptureConfig(),observe=observe,
                                events=lambda name,**fields:events.append((name,fields)))
        state=BridgeState(session)
        observation={}
        state.command('client',{'op':'observe'},observation)
        state.command('client',{'op':'acquire'},observation)
        response,_=state.command('client',{'op':'send','frame_id':1,'state':{'lx':240}},observation)
        self.assertEqual(response['delivery'],'pico_accepted_not_switch_delivery')
        self.assertFalse(response['receipt']['switch_delivery_verified'])
        self.assertEqual(endpoint.link.report[3],240)
        state.disconnected('client')
        self.assertEqual(endpoint.link.report,NEUTRAL)
        self.assertIsNone(state.owner)

    def connection(self,timeout=.2):
        master,slave=pty.openpty()
        self.addCleanup(os.close,master)
        self.addCleanup(os.close,slave)
        events=[]
        pad=open_pad('uart:'+os.ttyname(slave),timeout=timeout,events=lambda event,**fields:events.append((event,fields)))
        self.addCleanup(pad.close)
        endpoint=SerialEndpoint(master)
        self.addCleanup(endpoint.close)
        return pad,endpoint,events,os.ttyname(slave)

    def test_probe_is_read_only_and_ack_is_only_pico_acceptance(self):
        pad,endpoint,events,_=self.connection()
        startup=[fields for name,fields in events if name=='serial_startup']
        phases=['open_device','lock_device','read_attributes','set_attributes','flush_device']
        self.assertEqual([(row['phase'],row['status']) for row in startup],
                         [(phase,status) for phase in phases for status in ('started','completed')])
        self.assertTrue(all(row['duration_ns']>=0 for row in startup[1::2]))
        self.assertGreater(pad.probe(),0)
        self.assertIsNone(endpoint.link.session)
        self.assertTrue(all(m[0]==PROBE for m in endpoint.messages))
        pad.send(buttons=['A'],lx=240)
        self.assertEqual(endpoint.link.report,b"\x04\x00\x08\xf0\x80\x80\x80\x00")
        self.assertFalse(pad.receipt['switch_delivery_verified'])
        self.assertEqual(pad.delivery,'pico_accepted_not_switch_delivery')
        self.assertTrue([fields for name,fields in events if name=='controller_send'][0]['success'])
        pad.send()
        self.assertEqual(endpoint.link.report,NEUTRAL)

    def test_missing_ack_sends_neutral_without_replaying_action(self):
        pad,endpoint,events,_=self.connection(timeout=.05)
        endpoint.drop_state_ack=True
        with self.assertRaises(TimeoutError):
            pad.send(buttons=['A'])
        time.sleep(.03)
        self.assertTrue(pad.failed)
        self.assertEqual(endpoint.link.report,NEUTRAL)
        states=[m[3] for m in endpoint.messages if m[0]==STATE]
        self.assertEqual(sum(report!=NEUTRAL for report in states),1)
        with self.assertRaisesRegex(OSError,'reconnect'):
            pad.send(buttons=['A'])
        pad.send()
        self.assertEqual(pad.delivery,'unacknowledged')

    def test_usb_unavailable_rejects_non_neutral_and_never_caches_it(self):
        pad,endpoint,_,_=self.connection()
        endpoint.usb=False
        with self.assertRaisesRegex(OSError,'rejected'):
            pad.send(lx=240)
        endpoint.usb=True
        time.sleep(.02)
        self.assertEqual(endpoint.link.report,NEUTRAL)

    def test_usb_loss_during_release_fails_even_if_the_pico_is_neutral(self):
        pad, endpoint, events, _ = self.connection()
        session = SimpleNamespace(pad=pad, events=lambda name, **data: events.append((name, data)))
        bridge = BridgeState(session)
        frame = dict(index=1, captured=time.monotonic_ns())
        bridge.command("owner", dict(op="acquire"), frame)
        bridge.command("owner", dict(op="send", frame_id=1, state=dict(buttons=["A", "R"])), frame)
        endpoint.usb = False
        with self.assertRaisesRegex(RuntimeError, "release failed"):
            bridge.command("owner", dict(op="release"), frame)
        self.assertTrue(bridge.stopping.is_set())
        self.assertIsNone(bridge.owner)
        self.assertIsNone(pad.receipt)
        self.assertEqual(endpoint.link.report, NEUTRAL)
        sends = [data for name, data in events if name == "controller_send"]
        self.assertFalse(sends[1]["success"])
        self.assertFalse(sends[1]["receipt"]["usb_ready"])
        self.assertTrue(all(row["report_hex"] == NEUTRAL.hex() for row in sends[1:]))

    def test_caught_uart_timeout_cannot_finish_as_completed(self):
        pad, endpoint, _, port = self.connection(timeout=.05)
        endpoint.drop_state_ack = True
        with tempfile.TemporaryDirectory() as root, \
                patch("mac.storage.RUNS", Path(root)), \
                patch("mac.session.hardware_lock_path", return_value=Path(root)/"lock"), \
                patch("mac.session.open_pad", return_value=pad), \
                patch("mac.session.Capture") as capture:
            recorder = capture.return_value
            recorder.frames_received = recorder.audio_blocks_received = 0
            recorder.video_quality = recorder.audio_quality = None
            with self.assertRaisesRegex(RuntimeError, "UART"):
                with Session(root=root, controller_host="uart:"+port, prevent_idle_sleep=False) as session:
                    with self.assertRaises(TimeoutError):
                        session.pad.send(buttons=["A"])
            self.assertEqual(json.loads((session.directory/"session.json").read_text())["status"], "failed")
            self.assertEqual(pad.delivery, "unacknowledged")

    def test_second_open_is_exclusive_and_failure_does_not_unlock_owner(self):
        pad,endpoint,_,path=self.connection()
        with self.assertRaises(OSError):
            UARTPad(path)
        self.assertGreater(pad.probe(),0)
        with self.assertRaises(OSError):
            UARTPad(path)

    def test_disconnect_and_non_device_path_are_explicit_failures(self):
        with self.assertRaises(ValueError):
            UARTPad('/private/tmp/not-a-port')
        pad,endpoint,_,_=self.connection(timeout=.05)
        endpoint.close()
        # No responder: even an open device must not be reported as connected.
        with self.assertRaises(TimeoutError):
            pad.probe()

    def test_startup_failure_identifies_last_phase_and_releases_port(self):
        master,slave=pty.openpty()
        self.addCleanup(os.close,master)
        self.addCleanup(os.close,slave)
        records=[]
        with patch('mac.uart_pad.termios.tcgetattr',side_effect=OSError('simulated attribute failure')):
            with self.assertRaisesRegex(OSError,'simulated attribute failure'):
                UARTPad(os.ttyname(slave),events=lambda name,**fields:records.append((name,fields)))
        self.assertEqual([(r['phase'],r['status']) for _,r in records[-2:]],
                         [('read_attributes','started'),('read_attributes','failed')])
        self.assertEqual(records[-1][1]['error'],'OSError')
        reopened=UARTPad(os.ttyname(slave))
        self.addCleanup(reopened.close)

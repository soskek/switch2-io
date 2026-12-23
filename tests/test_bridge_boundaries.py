"""Controller release, transport and frame boundaries. No real pad or camera."""
from types import SimpleNamespace
import socket
import time
import unittest
from unittest.mock import Mock

from mac.bridge import BridgeState
from mac.bridge_client import BridgeClient, BridgeSession


class BoundaryTests(unittest.TestCase):
    def setUp(self):
        self.sent = []
        self.pad = SimpleNamespace(send=lambda **kw: self.sent.append(kw), command_id=1)
        self.session = SimpleNamespace(pad=self.pad, events=Mock())
        self.bridge = BridgeState(self.session)
        self.frame = dict(index=1, captured=time.monotonic_ns())
        self.command("acquire")
        self.command("send", frame_id=1, state={"buttons": ["A", "R"]})

    def command(self, op, **kw):
        return self.bridge.command("pad", dict(op=op, **kw), self.frame)

    def test_invalid_timeout_cannot_disable_watchdog(self):
        for lease in [float("nan"), float("inf"), 0, -1]:
            with self.subTest(lease=lease), self.assertRaises(ValueError):
                BridgeState(self.session, lease_seconds=lease)

    def test_release_receipt_is_for_last_neutral_and_frame_is_invalidated(self):
        def send(**state):
            self.sent.append(state)
            self.pad.command_id += 1
            self.pad.receipt = {"sequence": self.pad.command_id}
            self.pad.delivery = "pico_accepted_not_switch_delivery"

        self.pad.send = send
        result, _ = self.command("release")
        self.assertEqual(result["receipt"], {"sequence": 4})
        self.assertEqual(self.sent[-3:], [{}, {}, {}])
        self.command("acquire")
        with self.assertRaisesRegex(RuntimeError, "fresh observation"):
            self.command("send", frame_id=1, state={"buttons": ["R"]})

    def test_expiry_blocks_reacquiring_and_replaying_the_same_frame(self):
        self.bridge.expires = time.monotonic() - 1
        self.command("acquire")
        with self.assertRaisesRegex(RuntimeError, "fresh observation"):
            self.command("send", frame_id=1, state={"lx": 3})
        self.assertEqual([s for s in self.sent if s], [{"buttons": ["A", "R"]}])
        self.frame.update(index=2, captured=time.monotonic_ns())
        self.command("acquire")
        self.command("send", frame_id=2, state={"lx": 42})
        self.assertEqual(self.sent[-1], {"lx": 42})

    def test_failed_observe_and_future_clock_cannot_authorize_input(self):
        self.session.observe = Mock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            self.command("observe")
        self.assertEqual(self.frame, {})
        self.frame.update(index=2, captured=time.monotonic_ns()+1_000_000_000)
        with self.assertRaisesRegex(RuntimeError, "fresh observation"):
            self.command("send", frame_id=2, state={"lx": 253})

    def test_failed_release_stays_failed_after_socket_handler_catches_error(self):
        self.pad.send = Mock(side_effect=OSError("no ACK"))
        with self.assertRaisesRegex(RuntimeError, "release failed"):
            self.command("release")
        self.assertTrue(self.bridge.stopping.is_set())
        self.assertIsInstance(self.bridge.error, RuntimeError)
        self.assertIsNone(self.bridge.owner)
        self.assertEqual([c.kwargs for c in self.pad.send.call_args_list], [{}, {}, {}])

    def test_pad_transport_failure_does_not_leave_a_live_owner(self):
        self.pad.send = Mock(side_effect=[TimeoutError("no ACK"), None, None, None])
        with self.assertRaises(TimeoutError):
            self.command("send", frame_id=1, state={"lx": 3})
        self.assertIsNone(self.bridge.owner)
        self.assertIsInstance(self.bridge.error, TimeoutError)
        self.assertTrue(self.bridge.stopping.is_set())
        self.assertEqual([c.kwargs for c in self.pad.send.call_args_list], [{"lx": 3}, {}, {}, {}])


class ReplyTests(unittest.TestCase):
    def setUp(self):
        self.client = BridgeClient.__new__(BridgeClient)
        self.client.frame_id = 8
        self.client.command_id = 7
        self.client.receipt = {"sequence": 7}
        self.client.delivery = "pico_accepted_not_switch_delivery"

    def test_partial_reply_cannot_be_used_for_next_command(self):
        local, peer = socket.socketpair()
        self.addCleanup(local.close)
        self.addCleanup(peer.close)
        local.settimeout(.04)
        self.client.socket = local
        peer.sendall(b"\x00\x00")
        with self.assertRaises(TimeoutError):
            self.client.send(buttons=["R"])
        self.assertEqual(local.fileno(), -1)
        self.assertIsNone(self.client.receipt)
        self.assertIsNone(self.client.frame_id)

    def test_rejected_report_does_not_retain_a_previous_ack(self):
        self.client.request = Mock(side_effect=RuntimeError("rejected"))
        with self.assertRaises(RuntimeError):
            self.client.send(lx=1)
        self.assertIsNone(self.client.receipt)
        self.assertNotIn("accepted", self.client.delivery)

    def test_adapter_exposes_neutral_receipt_not_previous_action(self):
        session = BridgeSession.__new__(BridgeSession)
        session.client = self.client
        session.control = True
        self.client.request = Mock(return_value=(dict(command_id=10, delivery="unacknowledged", receipt=None), b""))
        session.send()
        self.assertEqual(session.command_id, 10)
        self.assertEqual(session.delivery, "unacknowledged")
        self.assertIsNone(session.receipt)
        self.assertIsNone(self.client.frame_id)

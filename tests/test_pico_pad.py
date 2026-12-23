"""Exercise host UDP behavior against a real loopback socket, without a Pico."""

import socket
import threading
import unittest
from unittest.mock import Mock

from mac.pico_pad import PicoPad


class PicoPadTests(unittest.TestCase):
    def test_probe_ignores_stale_nonce_and_other_sender(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(("127.0.0.1", 0))
            server.settimeout(2)
            errors = []

            def respond():
                try:
                    request, sender = server.recvfrom(64)
                    self.assertEqual(len(request), 12)
                    self.assertEqual(request[:4], b"ping")
                    server.sendto(b"pongoldnonce", sender)
                    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as other:
                        other.sendto(b"pong" + request[4:], sender)
                    server.sendto(b"pong" + request[4:], sender)
                except BaseException as error:
                    errors.append(error)

            thread = threading.Thread(target=respond)
            thread.start()
            events = Mock()
            try:
                with PicoPad("127.0.0.1", timeout=1, events=events) as pad:
                    pad.address = server.getsockname()
                    self.assertGreaterEqual(pad.probe(), 0)
                    self.assertEqual(pad.socket.gettimeout(), 1)
                events.assert_called_once()
                self.assertTrue(events.call_args.kwargs["success"])
            finally:
                thread.join(timeout=3)
            self.assertFalse(errors)

    def test_interrupt_during_hold_still_sends_and_records_release(self):
        events = Mock()
        with PicoPad("127.0.0.1", events=events) as pad:
            real_socket = pad.socket
            transport = Mock()
            transport.sendto.side_effect = [KeyboardInterrupt(), None, None, None]
            pad.socket = transport
            try:
                with self.assertRaises(KeyboardInterrupt):
                    pad.hold(1, buttons=("A",))
                reports = [call.args[0] for call in transport.sendto.call_args_list]
                self.assertEqual(reports[-3:], [b"\x00\x00\x08\x80\x80\x80\x80\x00"] * 3)
                self.assertEqual(events.call_count, 3)
                for call in events.call_args_list:
                    self.assertEqual(call.kwargs["delivery"], "unacknowledged")
            finally:
                real_socket.close()


if __name__ == "__main__":
    unittest.main()

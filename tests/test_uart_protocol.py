"""Framing, corruption, reconnect, replay protection and USB suspend semantics."""

import binascii
import random
import unittest

from pico.uart_protocol import ACK, HELLO, OK, PROBE, STATE, STALE_SEQUENCE, USB_UNAVAILABLE, WRONG_SESSION
from pico.uart_protocol import ControllerProtocol, NEUTRAL, Parser, crc16, encode


class UARTProtocolTests(unittest.TestCase):
    def test_crc_agrees_with_independent_stdlib_implementation(self):
        for data in (b"123456789",bytes(range(256)),bytes(22)):
            self.assertEqual(crc16(data),binascii.crc_hqx(data,0xffff))

    def test_all_fragment_boundaries_and_escaped_bytes(self):
        message=(STATE,0xc0db00ff,17,b"\xc0\xdb\x08\x80\x00\xff\x80\x00")
        packet=encode(*message)
        for cut in range(len(packet)+1):
            parser=Parser()
            self.assertEqual(parser.feed(packet[:cut])+parser.feed(packet[cut:]),[message])

    def test_corrupt_truncated_and_overlong_frames_resynchronize(self):
        packet=encode(STATE,1,2,NEUTRAL)
        good=encode(PROBE,3,4,b"12345678")
        expected=[(PROBE,3,4,b"12345678")]
        for index in range(1,len(packet)-1):
            damaged=packet[:index]+packet[index+1:]
            self.assertEqual(Parser().feed(damaged+good),expected)
        parser=Parser()
        parser.feed(b"x"*100000)
        self.assertLessEqual(len(parser.buffer),64)
        self.assertEqual(parser.feed(good),expected)
        rng=random.Random(42)
        noise=bytes(rng.randrange(256) for _ in range(1000))
        self.assertEqual(Parser().feed(noise+good),expected)

    def reply(self,link,kind,session,sequence,payload=b"",now=1,usb=True):
        frame=link.receive((kind,session,sequence,payload),now,usb)
        return Parser().feed(frame)[0][-1]

    def test_duplicates_and_old_sessions_do_not_extend_input_timeout(self):
        link=ControllerProtocol()
        self.reply(link,HELLO,10,0)
        active=b"\x04\x00\x08\xff\x80\x80\x80\x00"
        self.assertEqual(self.reply(link,STATE,10,1,active),bytes((OK,1)))
        deadline=link.expires
        self.assertEqual(self.reply(link,STATE,10,1,active,now=1.9)[0],STALE_SEQUENCE)
        self.assertEqual(link.expires,deadline)
        self.assertEqual(link.tick(2.01,True),NEUTRAL)
        self.reply(link,HELLO,11,0,now=2.1)
        self.assertEqual(self.reply(link,STATE,10,2,active,now=2.2)[0],WRONG_SESSION)
        self.assertEqual(link.report,NEUTRAL)

    def test_probe_does_not_arm_or_change_state_and_usb_resume_does_not_replay(self):
        link=ControllerProtocol()
        self.reply(link,PROBE,99,7,b"12345678")
        self.assertIsNone(link.session)
        self.reply(link,HELLO,10,0)
        active=b"\x04\x00\x08\xff\x80\x80\x80\x00"
        self.reply(link,STATE,10,1,active)
        before=link.expires
        self.reply(link,PROBE,99,9,b"12345678",now=1.1)
        self.assertEqual(link.expires,before)
        self.assertEqual(self.reply(link,STATE,10,2,active,now=1.2,usb=False)[0],USB_UNAVAILABLE)
        self.assertEqual(link.tick(1.3,True),NEUTRAL)
        self.assertEqual(self.reply(link,STATE,10,2,active,now=1.4)[0],STALE_SEQUENCE)
        self.assertEqual(link.report,NEUTRAL)

    def test_sequence_wrap_and_invalid_report(self):
        link=ControllerProtocol()
        self.reply(link,HELLO,1,0)
        link.sequence=0xffffffff
        self.assertEqual(self.reply(link,STATE,1,0,NEUTRAL)[0],OK)
        invalid=bytearray(NEUTRAL);invalid[2]=9
        self.assertNotEqual(self.reply(link,STATE,1,1,bytes(invalid))[0],OK)

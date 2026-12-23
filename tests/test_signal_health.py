"""Recognize the measured hardware error, without classifying game screens."""

import unittest
from dataclasses import replace

from mac.capture import Frame
from mac.signal_health import inspect_signal, reference


class SignalHealthTests(unittest.TestCase):
    def frame(self):
        metadata, rgb = reference()
        return Frame(1,0,1,metadata["width"],metadata["height"],rgb)

    def test_measured_error_screen_and_minor_pixel_noise(self):
        frame = self.frame()
        self.assertEqual(inspect_signal(frame)["status"],"known_no_signal")
        noisy = bytes(min(255,value+3) for value in frame.rgb)
        self.assertEqual(inspect_signal(replace(frame,rgb=noisy))["status"],"known_no_signal")

    def test_blank_bright_and_different_glyphs_are_unverified(self):
        frame = self.frame()
        for pixel in (b"\0\0\0",b"\xff\xff\0",b"\xff\xff\xff"):
            self.assertEqual(inspect_signal(replace(frame,rgb=pixel*(frame.width*frame.height)))["status"],"unverified")
        # Moving the OSD by 40 pixels makes this calibration inapplicable.
        self.assertEqual(inspect_signal(replace(frame,rgb=frame.rgb[-120:]+frame.rgb[:-120]))["status"],"unverified")

    def test_other_device_resolution_and_synthetic_do_not_assert_hdmi_health(self):
        frame = self.frame()
        self.assertEqual(inspect_signal(frame,video_device="other")["status"],"unverified")
        self.assertEqual(inspect_signal(replace(frame,width=320))["status"],"unverified")
        self.assertEqual(inspect_signal(frame,synthetic=True)["status"],"synthetic")

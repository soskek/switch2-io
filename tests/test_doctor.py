"""Readiness diagnostics must never become controller input or settings edits."""

from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
from mac.audio import AudioBlock

from mac.capture import Frame
from mac.doctor import bounded_uart_probe, run_checks, uart_probe_samples
from mac.signal_health import reference


class DoctorTests(unittest.TestCase):
    def test_live_audio_gap_fails_diagnosis_while_pcm_is_still_arriving(self):
        class Client:
            def __init__(self,*args): pass
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def status(self):
                return dict(capture=dict(synthetic=True,audio_device='capture'),bridge_id='test',directory='recording',
                            recording_quality=dict(audio=dict(samples=48000,gaps=1,status_errors=0)))
            def observe(self): return Frame(0,0,time.monotonic_ns(),1,1,b'abc')
            def audio(self): return AudioBlock(0,0,time.monotonic_ns(),480,bytes(1920))
        with patch('mac.doctor.BridgeClient',Client),patch('mac.doctor.platform.machine',return_value='arm64'):
            result=run_checks(bridge='test.sock')
        self.assertFalse(result['passed'])
        self.assertEqual(result['checks']['capture_observed']['status'],'passed')
        self.assertEqual(result['checks']['audio_continuity_counters']['status'],'failed')

    def test_no_signal_is_failed_even_when_usb_capture_is_running(self):
        metadata,rgb=reference()
        class Client:
            def __init__(self,*args): pass
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def status(self):
                return dict(capture=dict(synthetic=False,audio_device=None,video_device="UGREEN 15389"),
                            bridge_id="test",directory="recording")
            def observe(self):
                return Frame(1,0,time.monotonic_ns(),metadata["width"],metadata["height"],rgb)
        with tempfile.TemporaryDirectory() as root,patch("mac.doctor.BridgeClient",Client), \
             patch("mac.doctor.platform.machine",return_value="arm64"):
            snapshot=Path(root)/"error.png"
            result=run_checks(bridge="test.sock",snapshot=snapshot)
            self.assertFalse(result["passed"])
            self.assertEqual(result["checks"]["capture_observed"]["status"],"passed")
            self.assertEqual(result["checks"]["hdmi_signal"]["status"],"failed")
            self.assertTrue(snapshot.is_file())

    def test_interrupt_is_not_hidden_by_report_finalization(self):
        with patch("mac.doctor.find_ffmpeg",side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                run_checks()

    def test_probe_is_opt_in_and_never_sends_controller_state(self):
        calls=[]
        class Pad:
            def __init__(self,*args,**kwargs): pass
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def probe(self): calls.append("probe"); return 7
            def send(self,**state): raise AssertionError("diagnostic sent gamepad input")
        devices={kind:[dict(index=0,name="UGREEN 15389")] for kind in ("video","audio")}
        with tempfile.TemporaryDirectory() as root, \
             patch("mac.doctor.hardware_lock_path",return_value=Path(root)/"hardware.lock"), \
             patch("mac.doctor.open_pad",Pad),patch("mac.doctor.platform.machine",return_value="arm64"), \
             patch("mac.doctor.find_ffmpeg",return_value="ffmpeg"),patch("mac.doctor.list_devices",return_value=devices):
            result=run_checks()
            self.assertTrue(result["passed"])
            self.assertFalse(calls)
            result=run_checks(probe=True)
        self.assertEqual(calls,["probe"]*3)
        self.assertFalse(result["controller_input_sent"])
        self.assertFalse(result["network_settings_changed"])
        self.assertFalse(result["checks"]["pico_udp"]["details"]["input_delivery_tested"])

    def test_live_bridge_observation_saves_image_but_active_lease_defers_udp(self):
        class Client:
            def __init__(self,*args): pass
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def status(self):
                return dict(capture=dict(synthetic=True,audio_device=None),controller_leased=True,
                            bridge_id="test",directory="recording")
            def observe(self): return Frame(3,0,time.monotonic_ns(),1,1,b"abc")
        with tempfile.TemporaryDirectory() as root,patch("mac.doctor.BridgeClient",Client), \
             patch("mac.doctor.open_pad",side_effect=AssertionError("probe during active input")), \
             patch("mac.doctor.platform.machine",return_value="arm64"):
            snapshot=Path(root)/"image.png"
            result=run_checks(bridge="test.sock",probe=True,snapshot=snapshot)
            self.assertTrue(result["passed"])
            self.assertEqual(result["checks"]["pico_udp"]["status"],"skipped")
            self.assertTrue(snapshot.read_bytes().startswith(b"\x89PNG"))
            self.assertEqual(result["checks"]["capture_observed"]["details"]["source"],"synthetic")

    def test_uart_diagnosis_uses_one_connection_for_three_probes(self):
        host = "uart:/dev/probe"
        with patch("mac.doctor.open_pad") as open_pad:
            pad = open_pad.return_value.__enter__.return_value
            pad.probe.side_effect = [7, 8, 9]
            self.assertEqual(uart_probe_samples(host, None), [7, 8, 9])
        open_pad.assert_called_once_with(host, timeout=.5, events=None)
        pad.send.assert_not_called()

    def test_pico_only_does_not_open_capture(self):
        with tempfile.TemporaryDirectory() as root, \
             patch("mac.doctor.hardware_lock_path", return_value=Path(root)/"hardware.lock"), \
             patch("mac.doctor.bounded_uart_probe", return_value=[1, 2, 3]) as probe, \
             patch("mac.doctor.find_ffmpeg", side_effect=AssertionError("opened capture")), \
             patch("mac.doctor.platform.machine", return_value="arm64"):
            result = run_checks(pico_only=True, host="uart:/dev/probe")
        probe.assert_called_once_with("uart:/dev/probe")
        self.assertTrue(result["passed"])
        self.assertNotIn("capture_enumerated", result["checks"])
        self.assertFalse(result["controller_input_sent"])

    def test_uart_open_timeout_reports_last_complete_startup_event(self):
        output = b'{"event":"serial_startup","phase":"open_device"}\n{"event":'
        error = subprocess.TimeoutExpired(["worker"], 8, output=output)
        with patch("mac.doctor.subprocess.run", side_effect=error) as run:
            with self.assertRaisesRegex(TimeoutError, r"8s \(open_device\)"):
                bounded_uart_probe("uart:/dev/probe")
        self.assertEqual(run.call_args.kwargs["timeout"], 8)

from types import SimpleNamespace
import time
import unittest
from unittest.mock import Mock
from mac.play import controls, neutral, loop, BUTTONS, AXES


class PlayTest(unittest.TestCase):
    def sample(self):
        return {"hat":8, **dict.fromkeys(AXES.values(),0.), **dict.fromkeys(BUTTONS,False)}

    def test_mapping(self):
        s = self.sample()
        self.assertTrue(neutral(controls(s)))
        s.update(left_x=-1., left_y=1., face_right=True, right_shoulder=True)
        self.assertEqual(controls(s),dict(lx=0,ly=255,rx=128,ry=128,buttons=["A","R"],hat=8))
        for v in [float("nan"), 1.01, True]:
            with self.assertRaises(ValueError):
                controls(dict(s,left_x=v))

    def test_preview_and_release(self):
        for send in (False,True):
            c=Mock()
            c.status.return_value={"directory":"test","controller_enabled":True}
            f=SimpleNamespace(index=4,capture_monotonic_ns=time.monotonic_ns())
            c.observe.side_effect=[f,RuntimeError("test end")]
            with self.assertRaisesRegex(RuntimeError,"test end"):
                loop(c,SimpleNamespace(send=send,seconds=5),lambda: (controls(self.sample()),123))
            self.assertEqual(c.send.call_count,int(send))
            self.assertEqual(c.release.call_count,int(send))
            self.assertEqual(c.note.call_count,int(send))

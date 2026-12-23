"""Recognize a calibrated capture-device error screen, not game semantics.

Not matching this signature is unverified, never proof of a valid HDMI signal.
Other resolutions/devices and different firmware OSDs need new calibration.
"""

import base64
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import zlib


@lru_cache(maxsize=1)
def reference():
    metadata = json.loads((Path(__file__).parent / "calibration/ugreen15389-no-signal.json").read_text())
    rgb = zlib.decompress(base64.b64decode(metadata["rgb_zlib_base64"]))
    if len(rgb) != metadata["width"]*metadata["height"]*3 or hashlib.sha256(rgb).hexdigest() != metadata["sha256"]:
        raise ValueError("corrupt capture-device calibration")
    return metadata, rgb


@lru_cache(maxsize=1)
def probes():
    metadata, rgb = reference()
    width = metadata["width"]
    glyph = [i for i in range(0,len(rgb),3) if rgb[i]>100 and rgb[i+1]>100 and rgb[i+2]<100]
    if len(glyph) < 100:
        raise ValueError("capture calibration has no error glyphs")
    xs, ys = [i//3%width for i in glyph], [i//3//width for i in glyph]
    background = [3*(y*width+x) for y in range(min(ys)-3,max(ys)+4)
                  for x in range(min(xs)-3,max(xs)+4) if max(rgb[3*(y*width+x):3*(y*width+x)+3])<20]
    return tuple(tuple((i, rgb[i:i+3]) for i in group[::max(1,len(group)//300)]) for group in (glyph,background))


def inspect_signal(frame, *, video_device="UGREEN 15389", synthetic=False):
    if synthetic:
        return dict(status="synthetic", reason="no HDMI source")
    metadata, _ = reference()
    if (video_device,frame.width,frame.height) != (metadata["video_device"],metadata["width"],metadata["height"]):
        return dict(status="unverified", reason="no calibration for this device/resolution")
    if len(frame.rgb) != frame.width*frame.height*3:
        raise ValueError("invalid RGB frame")
    ratios = [sum(all(abs(frame.rgb[i+c]-expected[c]) <= 12 for c in range(3))
                  for i,expected in group)/len(group) for group in probes()]
    matched = min(ratios) >= .98
    blank = all(max(frame.rgb[i:i+3]) <= 16 for i in range(0,len(frame.rgb),3*97))
    return dict(status="known_no_signal" if matched else "unverified",
                reason="matched capture-device No Signal OSD" if matched else "known error screen not matched; HDMI content not verified",
                glyph_match=ratios[0], background_match=ratios[1],blank=blank)

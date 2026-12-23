# Reproducing Switch 2 I/O

Read README.md for wiring, commands and expected results. Run commands at the repository root. The Mac captures HDMI and presents a local Unix socket. The Pico receives UART state reports and acts as a USB gamepad. The project has no dependency on an outside training repository.

1. Start with Python 3.12, `uv sync --locked --python 3.12`, `.venv/bin/python -m unittest discover -s tests` and `.venv/bin/python tests/smoke.py`. Synthetic capture does not exercise AVFoundation, real audio, the UART or USB.
2. Use `mac.doctor` and a short `mac.bridge --no-controller` session before trying any game input. Check the saved observation and audio. Close your bridge before opening the serial port for a probe. Use the exact device paths found on this host.
3. Check physical wiring, the Pico board variant and the target volume before copying any firmware. Back up existing files. Use the U connector, GP0/GP1 and GND. See README for the editable-drive boot procedure.
4. For a new driver, implement `drive(frame)` in `mac/play.py`. Retain the observation age check, finite run time, exclusive lease and final release. Without `--send`, the example only displays decisions. Use a short, attended offline trial for hardware verification.
5. Stop the bridge you started. Run `mac.verify_recording` on its closed directory. Report the frame count, input count, gaps and verification status. Distinguish a serial acknowledgment from on-screen movement. Keep local device names and recordings under the ignored runs directory.

# switch2-io

[日本語](README.md)

This kit lets a Mac read the video from a Switch 2 and send it controller inputs from a DualSense or Python. You can record video, game audio and timestamped inputs. The driving models and gameplay recordings are not included.

![Video goes to the Mac. Human and AI controls return through a Pico.](docs/wiring.svg)

I used an Apple M4 Mac with 32 GB of memory. The game runs on the docked Switch 2. The Mac uses FFmpeg’s AVFoundation input for video and records audio separately. OBS is optional.

For recording alone, follow steps 1 and 6. To control the Switch 2, connect the Pico in steps 2 and 3. Then use a DualSense in step 4 or send inputs from Python in step 5.

## First check

Run the commands from the root of the repository. The diagnostic in step 1 expects an Apple Silicon Mac running arm64 Python. Install [uv](https://docs.astral.sh/uv/getting-started/installation/) on your Mac. For a DualSense, you’ll also need `swiftc` from the Xcode Command Line Tools. The `imageio-ffmpeg` package installed by `uv sync` includes FFmpeg.

```sh
uv sync --locked --python 3.12
.venv/bin/python -m unittest discover -s tests
.venv/bin/python tests/smoke.py
```

The last command runs for about three seconds using synthetic video. It works without a camera, microphone or Pico. It reads frames through a local Unix socket, reopens the recording and checks the frame count. Look for `Synthetic recording verified`. The test cleans up its temporary recording automatically.

## Parts and example suppliers

| Purpose | Example | Approx. price |
|---|---|---:|
| Capture HDMI video and audio on the Mac | [UGREEN 15389](https://item.rakuten.co.jp/ugreen-gear/15389/) ([store price list](https://item.rakuten.co.jp/ugreen-gear/c/0000000167/)) | ¥3,699 |
| Connect the Mac’s USB to the Pico’s UART | [Raspberry Pi Debug Probe](https://www.switch-science.com/products/8708) | ¥2,530 |
| Act as a USB gamepad for the Switch 2 | [Raspberry Pi Pico 2 WH](https://www.switch-science.com/products/10258) | ¥1,760 |
| Connect the Pico to the dock | [USB Type-A to Micro-B data cable](https://akizukidenshi.com/catalog/g/g107607) | ¥170 |
| Total | Excluding shipping and adapters | ¥8,159 |

These are example prices in Japan. I already had a Switch 2, dock, power supply, HDMI cable, Mac and DualSense. The Pico 2 WH is a Pico 2 W with headers fitted. Use the female jumper cable and USB cable supplied with the probe. Depending on the ports on your Mac, you may need a USB hub or USB-C adapter. A board without headers will need a different wiring arrangement.

**Before recording**

Recordings can include account names and notifications. Select the capture card as your audio input. Before sharing diagnostics, check screenshots and look for usernames, device names and local file paths in the logs.

## 1. Try capture on its own

Connect the dock’s HDMI output to the UGREEN and the UGREEN’s USB cable to the Mac. Grant macOS camera and microphone permissions to the app running these commands. The audio source is set to the UGREEN. There’s no automatic fallback to the built-in microphone.

```sh
.venv/bin/python -m mac.session devices
```

Check the video and audio device names in the list. The recording command below uses a UGREEN 15389. For other hardware, add `--video "video device name" --audio "audio device name"` to every command that starts a recording. Use `--no-audio` to test video alone.

```sh
.venv/bin/python -m mac.bridge --no-controller --seconds 90 --segment-seconds 30
```

Once recording starts, open another terminal in the same directory and run the following commands.

```sh
.venv/bin/python -m mac.doctor --bridge "/tmp/switch2ai-$(id -u).sock"
.venv/bin/python -m mac.play --seconds 5
.venv/bin/python -m mac.bridge --stop
```

Open `runs/health/.../observation.png` from the diagnostic output and check that it shows the game. A `passed` message alone can’t tell you whether you’re capturing the right video and audio. The first terminal prints the recording path under `directory`. See [step 6](#6-match-recordings-to-inputs) to check the recording. Automatic detection of a missing signal only recognizes a specific UGREEN 15389 error screen.

### Optional preview while you play

In OBS Studio, go to Sources → + → Video Capture Device and select `UGREEN 15389` to see the game on your Mac. See [OBS video capture sources](https://obsproject.com/kb/video-capture-sources).

`mac.bridge` reads the capture card directly. You can leave the virtual camera and recording in OBS off. If opening OBS changes the resolution or blocks access to the device, close OBS and repeat step 1 with just the bridge.

## 2. Turn the Pico into a USB controller

Back up any files already on the board. You’ll move the Pico’s USB connection between the Mac and the dock.

1. Get the [CircuitPython UF2 for the Pico 2 W](https://circuitpython.org/board/raspberry_pi_pico2_w/). I used 10.3.1. The Pico 2 WH uses the same file.
2. Hold BOOTSEL while plugging the Pico into your Mac with a USB data cable. Copy the UF2 to the RP2350 drive. After the board restarts, you should see CIRCUITPY.
3. Copy the following four files from `pico/` to the root of CIRCUITPY. Copying the enclosing folder will prevent the program from starting. These commands assume the volume is named CIRCUITPY.

```sh
ls /Volumes/CIRCUITPY
cp pico/uart_protocol.py pico/settings.toml pico/code.py pico/boot.py /Volumes/CIRCUITPY/
for file in uart_protocol.py settings.toml code.py boot.py; do
    cmp "pico/$file" "/Volumes/CIRCUITPY/$file" || exit 1
done
```

Eject the drive in Finder and unplug the cable. On a normal boot, `boot.py` starts the Pico as a USB gamepad and hides the drive. To edit the files again, plug it into the Mac, unplug it once within four seconds of startup and reconnect it. The drive will appear on the next boot. Eject it and reconnect to return to normal operation.

## 3. Wire the Mac to the Pico

Disconnect power before wiring. Use the probe’s **U** connector. The D connector and the Pico’s SWD port serve other purposes. Hold the Pico with the components facing you and the Micro-B port at the top. Physical pins 1, 2 and 3 run down the left side from the top.

| Probe cable | Pico signal | Physical pin |
|---|---|---:|
| Yellow RX | GP0 / UART0 TX | 1 |
| Orange TX | GP1 / UART0 RX | 2 |
| Black GND | GND | 3 |

This is a 3.3 V UART. Connect only the two signal wires and common ground. Do not add a power wire. Check the [official serial connections](https://www.raspberrypi.com/documentation/microcontrollers/debug-probe.html#serial-connections) and the [Pico 2 W pinout](https://datasheets.raspberrypi.com/picow/pico-2-w-pinout.pdf).

Connect the Pico’s USB port to the dock and the probe’s USB port to the Mac. Wake the Switch 2 and wait for the Pico’s LED to start blinking. It won’t answer UART requests during the first four seconds of startup. Compare the port listings before and after plugging in the probe. Replace XXXX with the value for your device.

```sh
ls /dev/cu.usbmodem*
PORT=/dev/cu.usbmodemXXXX
.venv/bin/python -m mac.doctor --pico-only --host "uart:$PORT"
```

This diagnostic sends no game inputs. Three UART replies confirm communication with the Pico. Check separately that inputs reach the Switch 2 on screen. Run the serial diagnostic and the recording bridge one at a time.

## 4. Drive with a DualSense

Connect a DualSense to the Mac via USB or Bluetooth. The reader uses the macOS GameController framework.

```sh
mkdir -p runs
swiftc -module-cache-path "$PWD/runs/swift-cache" -o runs/gamepad mac/gamepad.swift
runs/gamepad list
```

Use the terminal where you set `PORT` in step 3. If you opened a new one, set `PORT` again. Stay offline and use your existing controller to open Change Grip/Order on the Switch 2.

```sh
.venv/bin/python -m mac.bridge --host "uart:$PORT" --seconds 600 --segment-seconds 30 --observation-max-age 0.15
```

In another terminal, set `PAD` to a name from the `names` list. Start with a ten-second preview. Leave the controller alone for the first half second, then move a stick and check that the displayed values change.

```sh
PAD="DualSense Wireless Controller"
.venv/bin/python -m mac.play --dual "$PAD" --seconds 10
```

Once the preview works, run the following command in the same terminal. The `--send` flag sends live inputs to the Switch 2.

```sh
.venv/bin/python -m mac.play --dual "$PAD" --seconds 300 --send
```

Press L1 and R1 together and check that a USB controller appears on the Switch 2 pairing screen. The buttons map by position. Circle is A, cross is B, triangle is X, square is Y, L1 is L and R1 is R. While you drive, the Mac captures the screen and forwards the controller state to the Pico. This distribution omits the game-specific segment detection I used for the article and routes the DualSense through the shared bridge.

To stop sending inputs, press Ctrl+C in `mac.play` or click and hold both sticks for half a second. The bridge keeps recording. Check its status and stop the recording with the following commands.

```sh
.venv/bin/python -m mac.bridge --status
.venv/bin/python -m mac.bridge --stop
```

## 5. Hand over to Python

The default `drive(frame)` in `mac/play.py` returns neutral inputs. `frame.rgb` contains the 640 × 360 image as RGB bytes and `frame.index` is the observed frame number. Return a state like `dict(lx=128, ly=128, buttons=[])`. The horizontal range goes from 0 at full left through 128 at center to 255 at full right. For A and R together, use `buttons=["A", "R"]`.

For the vertical axis, `ly` goes from 0 at the top to 255 at the bottom. See [`BUTTON_BITS`](mac/pico_pad.py) for button names.

If you stopped recording in step 4, start the bridge again with the same command. Omit `--dual` when running `mac.play`. Preview your code’s decisions and check them before trying it on the console.

```sh
.venv/bin/python -m mac.play --seconds 10
```

If the preview looks right, send inputs to the console for three seconds.

```sh
.venv/bin/python -m mac.play --seconds 3 --send
```

By default the program sends one controller state roughly every 50 ms after receiving a new image. Use only one sending client per bridge. If communication stops, the bridge’s control lease expires and the Pico has its own timeout to release the last input.

## 6. Match recordings to inputs

After the recording bridge exits, pass the actual folder it printed under `directory`.

```sh
.venv/bin/python -m mac.verify_recording runs/bridge/RECORDING_DIRECTORY
```

- `segments/` holds the video and audio segments. `recording.json` lists them and `session.json` records the final session state. If you captured audio, play the WAV and listen for game sound.
- In `events.jsonl`, a `frame` event records the capture timestamp and frame number. A `controller_send` event includes the `state`, `command_id`, send time and success flag. Use the `frame_id` and `command_id` in `bridge_action` to associate an input with the frame that prompted it.
- Image `capture_monotonic_ns` and input `send_monotonic_ns` use the same monotonic clock on the Mac, in nanoseconds. Frames can drop, so dividing the frame index by 60 won’t give you a reliable timestamp. The Pico’s acknowledgment and the moment the game applies an input are separate events.
- Keep `runs/` out of commits. It contains raw recordings and device information.

## Example request for a coding agent

> Read README.en.md and AGENTS.md and run the synthetic tests first. Then list video and audio devices on this Mac and try recording alone. Report a sample frame, whether there’s audio, the recording path and the verification results after closing the recording. Check the wiring and device names, test the UART response, then read DualSense inputs without sending them. When we try sending inputs on the actual console, report separately whether you could match the inputs to frames in the log and whether the Switch 2 screen responded.

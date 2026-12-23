# switch2-io

[English](README.en.md)

Switch 2の画面をMacで読み、DualSenseまたはPythonからSwitch 2にコントローラ入力を送るためのコードです。映像、ゲーム音、入力時刻を記録できます。自動運転のモデルやゲームの録画は含みません。

![Switch 2の映像はMacへ。人間とAIの操作はPico経由でSwitch 2へ。](docs/wiring.svg)

記事の実験ではApple M4搭載のMac（32 GB）を使用しました。ゲームを動かすのはドックに挿したSwitch 2です。Mac側ではFFmpegのAVFoundation入力で映像を取得し、音声は別に収録します。OBSはプレイ中のプレビューに使えます。収録には不要です。

録画だけなら手順1と6で試せます。Switch 2を操作するなら手順2と3でPicoをつなぎ、手順4でDualSense、手順5でPythonから入力を送ります。

## 最初の確認

以下のコマンドは、ダウンロードしたリポジトリのルートで実行します。手順1の診断はApple SiliconのMacとarm64版のPythonを想定しています。Macに [uv](https://docs.astral.sh/uv/getting-started/installation/) を用意してください。DualSenseも使う場合はXcode Command Line Toolsの `swiftc` が必要です。FFmpegは `uv sync` で入る `imageio-ffmpeg` に同梱されています。

```sh
uv sync --locked --python 3.12
.venv/bin/python -m unittest discover -s tests
.venv/bin/python tests/smoke.py
```

最後のコマンドはカメラ、マイク、Picoを使わずに合成映像で約3秒走ります。ローカルのUnixソケットで画像を取得し、終了後に録画を読み直してフレーム数を照合します。`Synthetic recording verified` が出れば成功です。試験用の録画は一時ディレクトリに置き、自動で片付けます。

## 機材と購入先の例

| 用途 | 製品例 | 参考価格 |
|---|---|---:|
| HDMIをMacの映像・音声入力にする | [UGREEN 15389](https://item.rakuten.co.jp/ugreen-gear/15389/)（[店舗の価格表](https://item.rakuten.co.jp/ugreen-gear/c/0000000167/)） | 3,699円 |
| MacのUSBとPicoのUARTをつなぐ | [Raspberry Pi Debug Probe](https://www.switch-science.com/products/8708) | 2,530円 |
| Switch 2に挿すUSBゲームパッドになる | [Raspberry Pi Pico 2 WH](https://www.switch-science.com/products/10258) | 1,760円 |
| Picoとドックのデータ通信 | [USB Type-A – Micro-Bケーブル](https://akizukidenshi.com/catalog/g/g107607) | 170円 |
| 合計 | 送料・変換アダプター別 | 8,159円 |

国内販売価格を使った試算です。手元のSwitch 2、ドック、ACアダプター、HDMIケーブル、Mac、DualSenseは含めていません。Pico 2 WHはピンヘッダー実装済みのPico 2 Wです。Probe付属のメス端子付きケーブルとUSBケーブルを使います。Macのポート構成によってはUSBハブやUSB-C変換が必要です。ヘッダーのない基板を使う場合は配線方法も変わります。

**録画の前に**　画面の通知やユーザー名もそのまま記録されます。音声入力にはキャプチャーボードを選んでください。診断結果を共有するときは、画像のほか、ログに含まれるMacのユーザー名や機器名、ファイルのパスも確認してください。

## 1. 映像だけで試す

ドックのHDMI出力をUGREENに、UGREENのUSBをMacにつなぎます。macOSのカメラ・マイク権限はコマンドを実行するアプリに付与します。音声はUGREENを指定しています。内蔵マイクには自動で切り替わりません。

```sh
.venv/bin/python -m mac.session devices
```

一覧で映像・音声の機器名を確認してから、次のコマンドで録画を始めます。UGREEN 15389以外を使う場合は、以降の録画開始コマンドに `--video "映像機器名" --audio "音声機器名"` を付けてください。音声を録らずに試す場合は `--no-audio` が使えます。

```sh
.venv/bin/python -m mac.bridge --no-controller --seconds 90 --segment-seconds 30
```

録画が始まったら、別のターミナルで同じフォルダに移動し、以下を実行します。

```sh
.venv/bin/python -m mac.doctor --bridge "/tmp/switch2ai-$(id -u).sock"
.venv/bin/python -m mac.play --seconds 5
.venv/bin/python -m mac.bridge --stop
```

診断の出力にある `runs/health/.../observation.png` を開き、ゲーム画面が写っているか確認します。`passed` だけでは正しい映像や音声の確認はできません。録画先は最初の端末の `directory` です。録画ファイルは[手順6](#6-録画と入力を照合する)で確認できます。無信号画面の自動判定はUGREEN 15389の特定の表示に限られます。

### 自分でプレイするときの画面表示（任意）

Macでゲーム画面を見ながらプレイしたい場合は、OBS Studioの「ソース」から「＋」→「映像キャプチャデバイス」を追加し、デバイスに `UGREEN 15389` を選ぶとプレビューできます。[OBSの映像入力の説明](https://obsproject.com/kb/video-capture-sources)

`mac.bridge` はキャプチャーボードから直接映像を読みます。OBSの仮想カメラや録画開始の操作は不要です。OBSと同時に開くと解像度が変わったり入力を開けなかったりする場合は、OBSを閉じ、ブリッジだけで手順1をやり直してください。

## 2. PicoをUSBコントローラにする

基板の既存のファイルは作業前に退避してください。PicoのUSBをMacとドックで差し替えて使います。

1. [Pico 2 W用CircuitPython](https://circuitpython.org/board/raspberry_pi_pico2_w/) のUF2を用意します。実験機は10.3.1でした。Pico 2 WHでも同じ基板用のファイルを使います。
2. BOOTSELを押しながらPicoをデータ通信可能なUSBケーブルでMacに接続し、RP2350ドライブにUF2をコピーします。再起動後、CIRCUITPYが現れます。
3. このリポジトリの `pico/` にある下の4ファイルをCIRCUITPY直下に置きます。フォルダごとコピーすると起動しません。以下はボリューム名がCIRCUITPYの場合です。

```sh
ls /Volumes/CIRCUITPY
cp pico/uart_protocol.py pico/settings.toml pico/code.py pico/boot.py /Volumes/CIRCUITPY/
for file in uart_protocol.py settings.toml code.py boot.py; do
    cmp "pico/$file" "/Volumes/CIRCUITPY/$file" || exit 1
done
```

Finderで取り出し、USBを抜きます。通常起動時にCIRCUITPYが見えなくなるのは `boot.py` がUSBゲームパッドとして起動するためです。もう一度編集する場合は、Macに接続して起動後4秒以内に一度抜き、挿し直します。次の起動で編集用ドライブが現れます。通常起動に戻すときは取り出して挿し直してください。

## 3. MacとPicoの間をつなぐ

電源を外して配線します。Probeの **U** 端子を使います。D端子やPicoのSWD端子は別用途です。PicoのMicro-B端子を上にして部品面を手前に向け、左上から下に物理ピン1、2、3です。

| Probeの付属線 | Picoの信号 | 物理ピン |
|---|---|---:|
| 黄 RX | GP0 / UART0 TX | 1 |
| 橙 TX | GP1 / UART0 RX | 2 |
| 黒 GND | GND | 3 |

3.3 VのUARTです。信号線2本と共通GNDだけを接続します。電源線を追加しないでください。[公式の結線図と信号仕様](https://www.raspberrypi.com/documentation/microcontrollers/debug-probe.html#serial-connections) と [Pico 2 Wのピン配置](https://datasheets.raspberrypi.com/picow/pico-2-w-pinout.pdf) も参照してください。

PicoのUSBをドックに、ProbeのUSBをMacにつなぎます。Switch 2のスリープを解除し、PicoのLEDが点滅するまで待ちます（起動後の最初の4秒間はUARTの応答がありません）。Probeを挿す前後の一覧を比べて対象ポートを特定します。下のXXXXは自分の環境に合わせます。

```sh
ls /dev/cu.usbmodem*
PORT=/dev/cu.usbmodemXXXX
.venv/bin/python -m mac.doctor --pico-only --host "uart:$PORT"
```

診断はゲーム操作を送信しません。3回のUART応答でPicoとの通信を確認します。Switch 2の画面に入力が反映されるかは別途確認が必要です。ポートを使う診断と録画ブリッジを同時に起動しないでください。

## 4. 人間がプレイする

DualSenseをMacにUSBまたはBluetoothで接続します。macOSのGameControllerで読みます。

```sh
mkdir -p runs
swiftc -module-cache-path "$PWD/runs/swift-cache" -o runs/gamepad mac/gamepad.swift
runs/gamepad list
```

手順3で `PORT` を設定したターミナルを使います。新しいターミナルなら `PORT` を設定し直してください。オフラインで、手元のコントローラからSwitch 2の「持ちかた／順番を変える」画面を開いておきます。

```sh
.venv/bin/python -m mac.bridge --host "uart:$PORT" --seconds 600 --segment-seconds 30 --observation-max-age 0.15
```

別のターミナルで `PAD` を先ほどの `names` にある機器名に合わせます。まずは10秒間のプレビューです。起動時はスティックとボタンから0.5秒以上手を離し、次にスティックを動かして表示が変わるか確認します。

```sh
PAD="DualSense Wireless Controller"
.venv/bin/python -m mac.play --dual "$PAD" --seconds 10
```

操作が読めたら、同じターミナルで `--send` を付けてSwitch 2に入力を送ります。

```sh
.venv/bin/python -m mac.play --dual "$PAD" --seconds 300 --send
```

L1とR1を同時に押し、Switch 2の登録画面にUSBコントローラが現れるか確認します。ボタンは位置で対応させており、○がA、×がB、△がX、□がY、L1がL、R1がRです。人間が運転するときもMacが画面を取得し、コントローラの状態をPicoに転送します。記事の収録用ツールからこの配布版ではゲーム専用の区間検出を外し、DualSenseも共通のブリッジに接続するようにしました。

操作を止めるには `mac.play` でCtrl+C、または左右スティックを同時に0.5秒押し込みます。ブリッジは録画を続けます。録画の状態を確認し、終了するには次のコマンドを使います。

```sh
.venv/bin/python -m mac.bridge --status
.venv/bin/python -m mac.bridge --stop
```

## 5. Pythonに交代する

`mac/play.py` の `drive(frame)` は最初はニュートラルを返します。たとえば `frame.rgb` は640×360のRGBバイト列で、`frame.index` は観測したフレームの番号です。戻り値は `dict(lx=128, ly=128, buttons=[])` の形で、左右は0が左端、128が中央、255が右端です。AとRの同時押しなら `buttons=["A", "R"]` とします。

縦方向の `ly` は上が0、下が255です。ボタン名は [`BUTTON_BITS`](mac/pico_pad.py) を参照してください。

手順4で録画を止めた場合は、もう一度同じ `mac.bridge` コマンドで開始します。`mac.play` では `--dual` を省きます。自分で用意した処理をまずプレビューし、内容を確認してから実機で試してください。

```sh
.venv/bin/python -m mac.play --seconds 10
```

プレビューに問題がなければ、3秒だけ実機に送信します。

```sh
.venv/bin/python -m mac.play --seconds 3 --send
```

既定の自動操作は約50ミリ秒間隔です。新しい画面を取得してから1回分の状態を送ります。同じブリッジに送信クライアントを複数つながないでください。通信が途絶えたときはブリッジの操作権が失効し、Pico側にも最後の入力を解除するタイムアウトがあります。

## 6. 録画と入力を照合する

録画ブリッジが終了してから、`directory` と表示された実際のフォルダを渡します。

```sh
.venv/bin/python -m mac.verify_recording runs/bridge/RECORDING_DIRECTORY
```

- `segments/` に分割動画と音声、`recording.json` に一覧、`session.json` に終了状態があります。音声ありのときはWAVを再生し、ゲーム音を確認します。
- `events.jsonl` の `frame` には画像の取得時刻とフレーム番号、`controller_send` には `state`、`command_id`、送信時刻、成功の有無が入ります。`bridge_action` の `frame_id` と `command_id` で、どの画像からどの操作を送ったかを対応させられます。
- 画像の `capture_monotonic_ns` と入力の `send_monotonic_ns` は同じMac上の単調時計で、単位はナノ秒です。途中でコマが抜けることがあるので、フレーム番号を60で割った値を時刻として使わないでください。Picoが応答した時刻と、ゲーム内で操作が反映される時刻は異なります。
- `runs/` には生の映像やデバイス情報が入ります。配布用のコードと一緒にコミットしないでください。

## コーディングエージェントに依頼する例

> READMEとAGENTS.mdを読み、まず合成映像でテストを完了してください。次に手元のMacで映像・音声デバイスを列挙し、録画だけを試してください。画面のサンプル、音声の有無、録画先、終了後の検証結果を報告してください。配線と機器名を確認してからUARTの応答を調べ、入力を送らずにDualSenseの操作を読み取れるところまで進めてください。実機で入力を送った段階では、操作と映像がログ上で対応したか、Switch 2の表示が変わったかを分けて記録してください。

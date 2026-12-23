import Dispatch
import Foundation
import GameController

func emit(_ record: [String: Any]) {
    do {
        let bytes = try JSONSerialization.data(withJSONObject: record)
        FileHandle.standardOutput.write(bytes + Data([10]))
    } catch {
        FileHandle.standardError.write(Data("Gamepad sample could not be encoded.\n".utf8))
        exit(EXIT_FAILURE)
    }
}

func name(_ controller: GCController) -> String {
    controller.vendorName ?? controller.productCategory
}

func hat(_ dpad: GCControllerDirectionPad) -> Int {
    let x = Int(dpad.right.isPressed ? 1 : 0) - Int(dpad.left.isPressed ? 1 : 0)
    let y = Int(dpad.down.isPressed ? 1 : 0) - Int(dpad.up.isPressed ? 1 : 0)
    switch (x, y) {
    case (0, -1): return 0
    case (1, -1): return 1
    case (1, 0): return 2
    case (1, 1): return 3
    case (0, 1): return 4
    case (-1, 1): return 5
    case (-1, 0): return 6
    case (-1, -1): return 7
    default: return 8
    }
}

GCController.shouldMonitorBackgroundEvents = true
RunLoop.current.run(until: Date().addingTimeInterval(0.35))
let args = Array(CommandLine.arguments.dropFirst())
let controllers = GCController.controllers().filter { $0.extendedGamepad != nil }

if args == ["list"] {
    emit(["kind": "devices", "names": controllers.map(name)])
    exit(EXIT_SUCCESS)
}
guard args.count == 2, args[0] == "read" else { exit(EXIT_FAILURE) }
let matches = controllers.filter { name($0) == args[1] }
guard matches.count == 1, let controller = matches.first, let pad = controller.extendedGamepad else {
    emit(["kind": "unavailable", "names": controllers.map(name)])
    exit(EXIT_FAILURE)
}

emit(["kind": "ready", "device": name(controller), "category": controller.productCategory])
var sequence: Int = 0
var stopStarted: UInt64?
func sample() {
    guard GCController.controllers().contains(where: { $0 === controller }) else {
        emit(["kind": "disconnected"])
        exit(EXIT_FAILURE)
    }
    let stamp = DispatchTime.now().uptimeNanoseconds
    let leftPress = pad.leftThumbstickButton?.isPressed ?? false
    let rightPress = pad.rightThumbstickButton?.isPressed ?? false
    let stopping = leftPress && rightPress
    if stopping {
        let began = stopStarted ?? stamp
        stopStarted = began
        if stamp - began >= 500_000_000 {
            emit(["kind": "operator_stop"])
            exit(EXIT_SUCCESS)
        }
    } else {
        stopStarted = nil
    }
    emit([
        "kind": "sample", "sequence": sequence, "sample_ns": stamp,
        "left_x": pad.leftThumbstick.xAxis.value, "left_y": -pad.leftThumbstick.yAxis.value,
        "right_x": pad.rightThumbstick.xAxis.value, "right_y": -pad.rightThumbstick.yAxis.value,
        "hat": hat(pad.dpad),
        "face_right": pad.buttonB.isPressed, "face_bottom": pad.buttonA.isPressed,
        "face_top": pad.buttonY.isPressed, "face_left": pad.buttonX.isPressed,
        "left_shoulder": pad.leftShoulder.isPressed, "right_shoulder": pad.rightShoulder.isPressed,
        "left_trigger": pad.leftTrigger.isPressed, "right_trigger": pad.rightTrigger.isPressed,
        "left_stick": leftPress && !stopping, "right_stick": rightPress && !stopping,
        "plus": pad.buttonMenu.isPressed, "minus": pad.buttonOptions?.isPressed ?? false,
    ])
    sequence += 1
}

sample()
let timer = Timer.scheduledTimer(withTimeInterval: 1.0 / 120, repeats: true) { _ in sample() }
withExtendedLifetime(timer) { RunLoop.current.run() }

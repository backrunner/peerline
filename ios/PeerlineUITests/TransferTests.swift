import XCTest

// The host fixture drives an unmodified CLI. Only the UI test runner knows the control URL.
final class TransferTests: XCTestCase {
    private let app = XCUIApplication()
    private var coordinator: URL?

    override func setUpWithError() throws {
        continueAfterFailure = false
        if let base = ProcessInfo.processInfo.environment["PEERLINE_TEST_COORDINATOR"] {
            coordinator = URL(string: base)
        }
        app.launchArguments = ["-AppleLanguages", "(en)", "-AppleLocale", "en_US"]
        app.launchEnvironment["PEERLINE_RENDEZVOUS_URLS"] = ProcessInfo.processInfo.environment["PEERLINE_TEST_RENDEZVOUS"] ?? "http://127.0.0.1:1"
        app.launch()
    }

    @MainActor func testReceiverLifecycle() throws {
        try startReceiver()
        app.buttons["receive.stop"].tap()
        XCTAssertTrue(app.buttons["receive.start"].waitForExistence(timeout: 12))
        XCTAssertFalse(app.staticTexts["receive.code"].exists)
    }

    @MainActor func testDirectRoundTrip() throws { try roundTrip(named: false) }
    @MainActor func testNamedRoundTrip() throws { try roundTrip(named: true) }

    @MainActor private func openTab(_ title: String) {
        // iPadOS can expose floating tabs as cells without a TabBar ancestor.
        let button = app.tabBars.buttons[title]
        if button.exists {
            button.tap()
        } else {
            app.descendants(matching: .any).matching(NSPredicate(format: "label == %@", title)).firstMatch.tap()
        }
    }

    @MainActor private func startReceiver() throws {
        openTab("Receive")
        app.buttons["receive.start"].tap()
        XCTAssertTrue(app.staticTexts["receive.code"].waitForExistence(timeout: 15))
    }

    @MainActor func testReceiveResume() throws {
        try XCTSkipIf(coordinator == nil, "Run ios/tests/interop.py with a desktop CLI.")
        try startReceiver()
        _ = try request("interrupt", pairing())
        let speed = app.staticTexts["transfer.speed"].firstMatch
        XCTAssertTrue(speed.waitForExistence(timeout: 5))
        XCTAssertTrue(app.staticTexts["transfer.progress"].firstMatch.exists)
        let monitor = XCTAttachment(screenshot: app.screenshot())
        monitor.name = "Receiver transfer monitor"
        monitor.lifetime = .keepAlways
        add(monitor)
        app.terminate()
        app.launch()
        try startReceiver()
        _ = try request("retry", pairing())
        XCTAssertTrue(app.descendants(matching: .any)["transfer.receipt"].firstMatch.waitForExistence(timeout: 12))
    }

    @MainActor func testFilesPickerSendResume() throws {
        try XCTSkipIf(coordinator == nil, "Run ios/tests/interop.py with a desktop CLI.")
        let peer = try request("picker", [:])
        let names = try ["empty", "payload"].map { try XCTUnwrap(peer[$0]) }
        app.buttons["send.chooseFiles"].tap()
        try pickFiles(names)
        XCTAssertTrue(app.staticTexts[names[1]].waitForExistence(timeout: 10))
        XCTAssertTrue(app.staticTexts[names[0]].exists)
        let folder = try XCTUnwrap(peer["folder"])
        app.buttons["send.chooseFolders"].tap()
        try pickFiles([folder])
        XCTAssertTrue(app.staticTexts[folder].waitForExistence(timeout: 10))
        enter(try XCTUnwrap(peer["target"]), field: "send.target")
        enter(try XCTUnwrap(peer["code"]), field: "send.code")
        app.buttons["send.start"].tap()
        _ = try request("sender-checkpoint", [:])
        app.terminate()
        let retry = try request("sender-retry", [:])
        app.launch()
        XCTAssertTrue(app.staticTexts[names[1]].waitForExistence(timeout: 10))
        XCTAssertTrue(app.staticTexts[names[0]].exists)
        XCTAssertTrue(app.staticTexts[folder].exists)
        enter(try XCTUnwrap(retry["target"]), field: "send.target")
        enter(try XCTUnwrap(retry["code"]), field: "send.code")
        app.buttons["send.start"].tap()
        XCTAssertTrue(app.descendants(matching: .any)["transfer.receipt"].firstMatch.waitForExistence(timeout: 30))
        _ = try request("sender-verify", [:])
    }

    @MainActor private func pickFiles(_ names: [String]) throws {
        let document: (String) -> XCUIElement = { name in
            let stem = (name as NSString).deletingPathExtension
            return self.app.cells.matching(NSPredicate(format: "label BEGINSWITH %@", stem)).firstMatch
        }
        let browse = app.tabBars.buttons["Browse"].firstMatch
        let local = app.cells.matching(NSPredicate(
            format: "identifier IN %@ OR label IN %@",
            ["DOC.sidebar.item.On My iPhone", "DOC.sidebar.item.On My iPad"],
            ["On My iPhone", "On My iPad"]
        )).firstMatch
        let first = document(names[0])
        // Files restores its last location, even between installations.
        for _ in 0..<4 {
            if first.waitForExistence(timeout: 2), first.isHittable { break }
            if local.isHittable { local.tap() }
            else if browse.isHittable { browse.tap() }
        }
        XCTAssertTrue(first.waitForExistence(timeout: 8))
        for name in names { document(name).tap() }
        // Files animates its confirmation control as the selection changes. Wait
        // for the picker to dismiss before querying rows with the same filenames.
        let open = app.buttons["Open"].firstMatch
        XCTAssertTrue(open.waitForExistence(timeout: 5))
        for _ in 0..<3 where open.exists {
            open.tap()
            if open.waitForNonExistence(timeout: 2) { break }
        }
        XCTAssertFalse(open.exists)
    }

    @MainActor private func pairing() throws -> [String: String] {
        let addresses = app.staticTexts.matching(identifier: "receive.address").allElementsBoundByIndex.map(\.label)
        return ["name": app.staticTexts["receive.name"].label, "code": app.staticTexts["receive.code"].label,
                "address": try XCTUnwrap(addresses.first { !$0.hasPrefix("[") } ?? addresses.first)]
    }

    @MainActor private func roundTrip(named: Bool) throws {
        try XCTSkipIf(coordinator == nil, "Run ios/tests/interop.py with a desktop CLI.")
        try startReceiver()
        if named {
            XCTAssertTrue(app.staticTexts["Enter this name and code on the sending device."].waitForExistence(timeout: 15))
        }
        var details = try pairing()
        details["mode"] = named ? "name" : "ip"
        let peer = try request("round-trip", details)
        let root = try XCTUnwrap(peer["root"])
        openTab("Inbox")
        let actions = app.buttons["actions." + root]
        // SwiftUI materializes list rows as they move into view.
        for _ in 0..<12 where !actions.isHittable { app.swipeUp() }
        XCTAssertTrue(actions.isHittable)
        actions.tap()
        app.buttons["Send with Peerline"].tap()
        XCTAssertTrue(app.staticTexts[root].waitForExistence(timeout: 10))

        enter(try XCTUnwrap(peer["target"]), field: "send.target")
        if !named {
            enter("wrong-pairing-code", field: "send.code")
            app.buttons["send.start"].tap()
            XCTAssertTrue(app.descendants(matching: .any)["transfer.issue"].firstMatch.waitForExistence(timeout: 18))
            XCTAssertTrue(app.staticTexts[root].exists)
        }
        enter(try XCTUnwrap(peer["code"]), field: "send.code")
        app.buttons["send.start"].tap()
        XCTAssertTrue(app.descendants(matching: .any)["transfer.receipt"].firstMatch.waitForExistence(timeout: 25))
        _ = try request("verify", ["root": root])
        openTab("Receive")
        app.buttons["receive.stop"].tap()
        XCTAssertTrue(app.buttons["receive.start"].waitForExistence(timeout: 12))
    }

    @MainActor private func enter(_ value: String, field identifier: String) {
        let field = app.textFields[identifier]
        let clear = app.buttons[identifier + ".clear"]
        if clear.exists { clear.tap() }
        field.tap()
        // Exercise the keyboard's Next and Done actions, including hardware Return.
        field.typeText(value + "\n")
    }

    private func request(_ operation: String, _ body: [String: String]) throws -> [String: String] {
        var request = URLRequest(url: try XCTUnwrap(coordinator).appendingPathComponent("test/" + operation))
        request.httpMethod = "POST"
        request.httpBody = try JSONEncoder().encode(body)
        request.setValue(ProcessInfo.processInfo.environment["PEERLINE_TEST_TOKEN"], forHTTPHeaderField: "X-Test-Token")
        request.timeoutInterval = 60
        let done = expectation(description: operation)
        let reply = Reply()
        URLSession.shared.dataTask(with: request) { data, response, error in
            defer { done.fulfill() }
            if let error { reply.result = .failure(error); return }
            if (response as? HTTPURLResponse)?.statusCode != 200 {
                let reason = String(decoding: data ?? Data(), as: UTF8.self)
                reply.result = .failure(NSError(domain: "PeerlineTests", code: 1, userInfo: [NSLocalizedDescriptionKey: reason]))
                return
            }
            reply.result = Result { try JSONDecoder().decode([String: String].self, from: data ?? Data()) }
        }.resume()
        wait(for: [done], timeout: 65)
        return try XCTUnwrap(reply.result).get()
    }

    private final class Reply: @unchecked Sendable { var result: Result<[String: String], Error>? }
}

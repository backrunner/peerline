import SwiftUI

struct SpeedSample: Identifiable {
    let elapsed: TimeInterval
    let bytesPerSecond: Double
    var id: TimeInterval { elapsed }
}

/// A rolling window of archive bytes observed during the data phase. The engine
/// reports the checkpoint offset before entering that phase on both endpoints.
struct TransferSpeeds {
    static let window: TimeInterval = 30
    private(set) var samples: [SpeedSample] = []
    private(set) var average: Double?
    private var started: ContinuousClock.Instant?
    private var previousTime = ContinuousClock.now
    private var previousBytes: Int64 = 0
    private var initialBytes: Int64 = 0

    mutating func begin(at now: ContinuousClock.Instant = .now, bytes: Int64) {
        self = TransferSpeeds()
        started = now
        previousTime = now
        previousBytes = bytes
        initialBytes = bytes
    }

    mutating func sample(at now: ContinuousClock.Instant = .now, bytes: Int64, finishing: Bool = false) {
        guard let started else { return }
        let interval = previousTime.duration(to: now).secondsValue
        let elapsed = started.duration(to: now).secondsValue
        // Very short transfers can finish within one delivery turn. A speed
        // derived from those timestamps would mostly measure callback latency.
        guard bytes >= previousBytes else {
            begin(at: now, bytes: bytes)
            return
        }
        if elapsed >= 0.15 { average = Double(bytes - initialBytes) / elapsed }
        guard interval >= (finishing ? 0.15 : 0.4) else { return }
        let rate = Double(bytes - previousBytes) / interval
        samples.removeAll { $0.elapsed < elapsed - Self.window }
        samples.append(SpeedSample(elapsed: elapsed, bytesPerSecond: rate))
        previousBytes = bytes
        previousTime = now
    }
}

private extension Duration {
    var secondsValue: TimeInterval {
        let parts = components
        return Double(parts.seconds) + Double(parts.attoseconds) * 1e-18
    }
}

struct TransferReceipt {
    let files: Int
    let bytes: Int64
    let speeds: TransferSpeeds
}

enum TransferPhase {
    case idle, opening, preparing, discovering, connecting, authenticating
    case waiting, transferring, confirming, verifying, stopping

    var title: LocalizedStringKey {
        switch self {
        case .idle: ""
        case .opening: "Opening receiver"
        case .preparing: "Preparing transfer"
        case .discovering: "Finding receiver"
        case .connecting: "Connecting"
        case .authenticating: "Checking pairing code"
        case .waiting: "Waiting for sender"
        case .transferring: "Transferring"
        case .confirming: "Waiting for confirmation"
        case .verifying: "Verifying files"
        case .stopping: "Stopping"
        }
    }
}

@MainActor
final class TransferModel: ObservableObject {
    let role: Role
    @Published private(set) var active = false
    @Published private(set) var phase: TransferPhase = .idle
    @Published private(set) var speeds = TransferSpeeds()
    @Published private(set) var moved: Int64 = 0
    @Published private(set) var total: Int64 = 0
    @Published private(set) var name = ""
    @Published private(set) var code = ""
    @Published private(set) var addresses: [String] = []
    @Published private(set) var registration: Bool?
    @Published private(set) var receipt: TransferReceipt?
    @Published private(set) var issue: String?

    var stopping: Bool { phase == .stopping }
    var listening: Bool { phase == .waiting }
    var hasTransferProgress: Bool { phase == .transferring || phase == .verifying || phase == .confirming }
    var fraction: Double? { total > 0 ? min(1, Double(moved) / Double(total)) : nil }

    private let background: BackgroundTransfer
    private var session: NativeSession?
    private var inBackground = false
    private var sampler: Task<Void, Never>?
    var onBatch: (() -> Void)?

    init(_ role: Role) {
        self.role = role
        background = BackgroundTransfer(role)
    }

    deinit { sampler?.cancel() }

    func start(_ request: SessionRequest) {
        guard !active else { return }
        issue = nil
        receipt = nil
        name = ""
        code = ""
        addresses = []
        registration = nil
        resetProgress()
        phase = role == .send ? .preparing : .opening
        do {
            let session = try NativeSession(request) { [weak self] event in self?.handle(event) }
            self.session = session
            active = true
            if role == .send { beginBackgroundTransfer() }
            session.start()
        } catch {
            phase = .idle
            issue = error.localizedDescription
        }
    }

    func stop() {
        guard active, !stopping else { return }
        finishSampling()
        phase = .stopping
        session?.cancel()
    }

    func sceneChanged(_ phase: ScenePhase) {
        inBackground = phase == .background
        if inBackground && active && !background.canContinue { stop() }
    }

    private func beginBackgroundTransfer() {
        let title = role == .send ? String(localized: "Sending files") : String(localized: "Receiving files")
        background.start(title: title) { [weak self] in self?.stop() }
    }

    private func beginSampling() {
        guard sampler == nil else { return }
        speeds.begin(bytes: moved)
        sampler = Task { [weak self] in
            while !Task.isCancelled {
                do { try await Task.sleep(for: .milliseconds(500)) }
                catch { return }
                guard let self else { return }
                speeds.sample(bytes: moved)
            }
        }
    }

    private func finishSampling() {
        guard let sampler else { return }
        sampler.cancel()
        self.sampler = nil
        speeds.sample(bytes: moved, finishing: true)
    }

    private func resetProgress() {
        sampler?.cancel()
        sampler = nil
        speeds = TransferSpeeds()
        moved = 0
        total = 0
    }

    private func handle(_ event: EngineEvent) {
        switch event.kind {
        case .stage:
            guard !stopping else { return }
            switch event.stage {
            case "discovering": phase = .discovering
            case "preparing": phase = .preparing
            case "connecting":
                resetProgress()
                issue = nil
                receipt = nil
                phase = .connecting
            case "authenticating":
                issue = nil
                receipt = nil
                phase = .authenticating
            case "transferring":
                phase = .transferring
                beginSampling()
                if role == .receive { beginBackgroundTransfer() }
                awaitConfirmationIfComplete()
            case "verifying":
                finishSampling()
                phase = .verifying
            default: break
            }
        case .pairing:
            name = event.name ?? ""
            code = event.code ?? ""
            if !stopping { phase = .waiting }
        case .addresses: addresses = event.addresses ?? []
        case .registration: registration = event.available
        case .progress:
            guard !stopping else { return }
            moved = max(0, event.done ?? 0)
            total = max(0, event.total ?? 0)
            background.progress(fraction ?? 0)
            awaitConfirmationIfComplete()
        case .batch:
            finishSampling()
            receipt = TransferReceipt(files: event.files ?? 0, bytes: event.bytes ?? 0, speeds: speeds)
            issue = nil
            background.finish(true)
            resetProgress()
            if !stopping { phase = role == .receive ? .waiting : .idle }
            onBatch?()
            if role == .receive && inBackground { stop() }
        case .attemptFailed, .failure:
            if !stopping { issue = Self.explain(event.message) }
            background.finish(false)
            resetProgress()
            if !stopping {
                phase = event.kind == .attemptFailed && role == .receive ? .waiting : .idle
                if inBackground && role == .receive { stop() }
            }
        case .stopped:
            background.finish(false)
            active = false
            session = nil
            phase = .idle
            name = ""
            code = ""
            addresses = []
            resetProgress()
        }
    }

    private func awaitConfirmationIfComplete() {
        if role == .send && phase == .transferring && total > 0 && moved >= total {
            finishSampling()
            phase = .confirming
        }
    }

    private static func explain(_ message: String?) -> String {
        guard let message else { return String(localized: "Transfer failed") }
        if message.localizedCaseInsensitiveContains("validating credentials") {
            return String(localized: "The pairing code did not match.")
        }
        if message.contains("Name lookup is unavailable") {
            return String(localized: "Name lookup is unavailable in this build. Use the receiver’s IP address.")
        }
        if message.contains("No reachable address") {
            return String(localized: "No reachable receiver found. Check the name and code, or enter an IP address.")
        }
        return message
    }
}

@MainActor
final class AppModel: ObservableObject {
    enum Tab { case send, receive, inbox }
    @Published var tab: Tab = .send
    @Published var target = UserDefaults.standard.string(forKey: "lastReceiver") ?? ""
    @Published var code = ""
    @Published private(set) var selection: [URL] = []
    @Published private(set) var importing = false
    @Published var fileError: String?
    @Published private(set) var inboxRevision = 0
    let store = FileStore()
    let sender = TransferModel(.send)
    let receiver = TransferModel(.receive)

    init() {
        do { try store.prepare(); selection = try store.selected() }
        catch { fileError = error.localizedDescription }
        receiver.onBatch = { [weak self] in self?.inboxRevision += 1 }
        sender.onBatch = { [weak self] in
            if let self { removeItems(selection) }
        }
    }

    func add(_ urls: [URL]) {
        guard !urls.isEmpty, !importing, !sender.active else { return }
        importing = true
        let files = store
        let existing = selection
        Task {
            do {
                try await Task.detached(priority: .userInitiated) { try files.importItems(urls, existing: existing) }.value
                selection = try files.selected()
            } catch { fileError = error.localizedDescription }
            importing = false
        }
    }

    func remove(_ item: URL) {
        guard !sender.active && !importing else { return }
        removeItems([item])
    }

    private func removeItems(_ items: [URL]) {
        importing = true
        let files = store
        Task {
            do {
                try await Task.detached(priority: .utility) {
                    for item in items { try files.remove(item) }
                }.value
            } catch { fileError = error.localizedDescription }
            do { selection = try files.selected() }
            catch { fileError = error.localizedDescription }
            importing = false
        }
    }

    func send() {
        guard !sender.active && !importing && !selection.isEmpty else { return }
        let address = target.trimmingCharacters(in: .whitespacesAndNewlines)
        let secret = code.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !address.isEmpty && !secret.isEmpty else { return }
        UserDefaults.standard.set(address, forKey: "lastReceiver")
        sender.start(.init(role: .send, target: address, code: secret, paths: selection.map(\.path), identity: store.identity.path))
    }

    func receive() { receiver.start(.init(role: .receive, destination: store.inbox.path, storage: store.incoming.path)) }
}

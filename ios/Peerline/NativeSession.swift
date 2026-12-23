import Foundation
import PeerlineKit

enum Role: String, Codable {
    case send, receive
}

struct SessionRequest: Encodable {
    let role: Role
    var target: String?
    var code: String?
    var paths: [String]?
    var identity: String?
    var destination: String?
    var storage: String?
}

struct EngineEvent: Decodable {
    enum Kind: String, Decodable {
        case stage, pairing, addresses, registration, progress, batch, attemptFailed, failure, stopped
    }
    let kind: Kind
    var stage: String?
    var name: String?
    var code: String?
    var addresses: [String]?
    var available: Bool?
    var done: Int64?
    var total: Int64?
    var files: Int?
    var bytes: Int64?
    var message: String?
}

// The worker owns the handle until Rust has returned. Only cancel crosses threads.
final class NativeSession: @unchecked Sendable {
    private let handle: OpaquePointer
    private let json: String
    private let deliver: @MainActor (EngineEvent) -> Void

    init(_ request: SessionRequest, deliver: @escaping @MainActor (EngineEvent) -> Void) throws {
        self.json = String(decoding: try JSONEncoder().encode(request), as: UTF8.self)
        self.deliver = deliver
        self.handle = peerline_session_new()
    }

    func start() {
        DispatchQueue.global(qos: .userInitiated).async { [self] in
            let context = Unmanaged.passUnretained(self).toOpaque()
            json.withCString { request in
                peerline_session_run(handle, request, { context, data in
                    guard let context, let data else { return }
                    let session = Unmanaged<NativeSession>.fromOpaque(context).takeUnretainedValue()
                    // Decode while the Rust string is valid. Preserve callback order on the main queue.
                    let event: EngineEvent
                    do {
                        event = try JSONDecoder().decode(EngineEvent.self, from: Data(bytes: data, count: strlen(data)))
                    } catch {
                        event = EngineEvent(kind: .failure, message: error.localizedDescription)
                        session.cancel()
                    }
                    DispatchQueue.main.async { session.deliver(event) }
                }, context)
            }
        }
    }

    func cancel() { peerline_session_cancel(handle) }
    deinit { peerline_session_free(handle) }
}

import Foundation

struct FileStore: Sendable {
    let inbox: URL
    let incoming: URL
    let outbox: URL
    let identity: URL

    init() {
        let manager = FileManager.default
        let support = manager.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
        identity = support.appendingPathComponent("peerline.toml")
        incoming = support.appendingPathComponent("Incoming", isDirectory: true)
        outbox = support.appendingPathComponent("Outbox", isDirectory: true)
        inbox = manager.urls(for: .documentDirectory, in: .userDomainMask)[0]
            .appendingPathComponent("Received", isDirectory: true)
    }

    func prepare() throws {
        try FileManager.default.createDirectory(at: inbox, withIntermediateDirectories: true)
        var privateData = URLResourceValues()
        privateData.isExcludedFromBackup = true
        for var directory in [outbox, incoming] {
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            try directory.setResourceValues(privateData)
        }
        // Extraction temporaries can survive termination. Checkpoints have their own subdirectory.
        for url in try FileManager.default.contentsOfDirectory(at: incoming, includingPropertiesForKeys: nil)
        where url.lastPathComponent.hasPrefix(".tmp") {
            try FileManager.default.removeItem(at: url)
        }
        // An interrupted provider copy was never committed to the user's selection.
        for url in try FileManager.default.contentsOfDirectory(at: outbox, includingPropertiesForKeys: nil)
        where url.lastPathComponent.hasPrefix(".import-") {
            try FileManager.default.removeItem(at: url)
        }
    }

    func selected() throws -> [URL] {
        let groups = try Self.entries(in: outbox)
        return try groups.flatMap { try Self.entries(in: $0, includeHidden: true) }
            .sorted { $0.lastPathComponent.localizedStandardCompare($1.lastPathComponent) == .orderedAscending }
    }

    static func entries(in directory: URL, includeHidden: Bool = false) throws -> [URL] {
        let contents = try FileManager.default.contentsOfDirectory(
            at: directory, includingPropertiesForKeys: [.isDirectoryKey, .fileSizeKey],
            options: includeHidden ? [] : [.skipsHiddenFiles]
        )
        return contents.sorted { $0.lastPathComponent.localizedStandardCompare($1.lastPathComponent) == .orderedAscending }
    }

    // Coordinate and stage on a worker. Rust only opens container-owned paths.
    func importItems(_ urls: [URL], existing: [URL]) throws {
        let manager = FileManager.default
        var names = Set(existing.map { $0.lastPathComponent.folding(options: [.caseInsensitive], locale: nil) })
        let id = UUID().uuidString
        let staging = outbox.appendingPathComponent(".import-" + id, isDirectory: true)
        try manager.createDirectory(at: staging, withIntermediateDirectories: true)
        defer { try? manager.removeItem(at: staging) }
        for url in urls {
            let name = url.lastPathComponent
            guard names.insert(name.folding(options: [.caseInsensitive], locale: nil)).inserted else {
                throw CocoaError(.fileWriteFileExists, userInfo: [NSFilePathErrorKey: name])
            }
            let scoped = url.startAccessingSecurityScopedResource()
            defer { if scoped { url.stopAccessingSecurityScopedResource() } }
            var coordinationError: NSError?
            var copyError: Error?
            NSFileCoordinator().coordinate(readingItemAt: url, options: [], error: &coordinationError) { source in
                do { try manager.copyItem(at: source, to: staging.appendingPathComponent(name)) }
                catch { copyError = error }
            }
            if let coordinationError { throw coordinationError }
            if let copyError { throw copyError }
        }
        try manager.moveItem(at: staging, to: outbox.appendingPathComponent(id, isDirectory: true))
    }

    func remove(_ item: URL) throws {
        let group = item.deletingLastPathComponent()
        guard group.deletingLastPathComponent().standardizedFileURL.path == outbox.standardizedFileURL.path else {
            throw CocoaError(.fileWriteNoPermission)
        }
        try FileManager.default.removeItem(at: item)
        if try FileManager.default.contentsOfDirectory(atPath: group.path).isEmpty {
            try FileManager.default.removeItem(at: group)
        }
    }
}

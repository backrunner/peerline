import SwiftUI
import UIKit
import UniformTypeIdentifiers
import QuickLook
import QuickLookThumbnailing

struct InboxView: View {
    @ObservedObject var model: AppModel
    let directory: URL

    @Environment(\.scenePhase) private var phase
    @Environment(\.dynamicTypeSize) private var typeSize
    @Environment(\.horizontalSizeClass) private var sizeClass
    @State private var items: [URL] = []
    @State private var query = ""
    @State private var selected: URL?
    @State private var presentation: FilePresentation?
    @State private var loadError: String?
    @State private var loaded = false
    @State private var latestReload = UUID()
    @FocusState private var searchFocused: Bool

    private var isRoot: Bool { directory == model.store.inbox }
    private var search: String { query.trimmingCharacters(in: .whitespacesAndNewlines) }
    private var results: [URL] {
        search.isEmpty ? items : items.filter { $0.lastPathComponent.localizedStandardContains(search) }
    }

    var body: some View {
        GeometryReader { geometry in
            let width = geometry.size.width
            let wide = width >= 820 && sizeClass == .regular && !typeSize.isAccessibilitySize
            if !items.isEmpty, loadError == nil {
                library(wide: wide, width: width)
            } else {
                ScrollView {
                    VStack(alignment: .leading, spacing: 0) {
                        if isRoot { title }
                        Spacer(minLength: 22)
                        emptyState(wide: wide)
                            .frame(maxWidth: .infinity)
                        Spacer(minLength: 22)
                    }
                    .padding(.horizontal, wide ? 32 : 20)
                    .padding(.vertical, 12)
                    .frame(minHeight: geometry.size.height)
                }
                .refreshable { await reload() }
            }
        }
        .background(Color.peerCanvas.ignoresSafeArea())
        .scrollDismissesKeyboard(.interactively)
        .navigationTitle(isRoot ? String(localized: "Inbox") : directory.lastPathComponent)
        .navigationBarTitleDisplayMode(.inline)
        .toolbar(isRoot ? .hidden : .visible, for: .navigationBar)
        .task(id: ReloadKey(isActive: phase == .active, revision: model.inboxRevision)) {
            if phase == .active { await reload() }
        }
        .sheet(item: $presentation) { destination in
            switch destination {
            case .export(let url):
                ExportPicker(url: url)
            case .preview(let url):
                NavigationStack {
                    FilePreview(url: url)
                        .navigationTitle(url.lastPathComponent)
                        .navigationBarTitleDisplayMode(.inline)
                        .toolbar {
                            ToolbarItem(placement: .confirmationAction) {
                                Button("Done") { presentation = nil }
                                    .accessibilityIdentifier("inbox.preview.done")
                            }
                        }
                }
            }
        }
    }

    private var title: some View {
        VStack(alignment: .leading, spacing: 3) {
            Text("Inbox")
                .font(.system(.largeTitle, design: .rounded, weight: .bold))
                .accessibilityAddTraits(.isHeader)
            Text("On this device")
                .font(.subheadline)
                .foregroundStyle(.secondary)
        }
    }

    private func library(wide: Bool, width: CGFloat) -> some View {
        let files = results
        let file = selected.flatMap { files.contains($0) ? $0 : nil } ?? files.first
        return VStack(alignment: .leading, spacing: 12) {
            if wide {
                HStack(spacing: 20) {
                    if isRoot { title }
                    Spacer()
                    searchBar.frame(maxWidth: 360)
                }
                Divider()
                HStack(alignment: .top, spacing: 24) {
                    ScrollView { browser(files: files, wide: true, selectedFile: file) }
                        .refreshable { await reload() }
                    if let file {
                        Divider()
                        ScrollView {
                            inspector(file, compact: false)
                        }
                        .frame(width: min(390, width * 0.31))
                    }
                }
            } else {
                ScrollView {
                    VStack(alignment: .leading, spacing: 14) {
                        if isRoot { title }
                        if items.count > 1 || !query.isEmpty { searchBar }
                        if items.count == 1, search.isEmpty, let file, !file.hasDirectoryPath {
                            inspector(file, compact: true)
                        } else {
                            browser(files: files, wide: false, selectedFile: nil)
                        }
                    }
                    .padding(.bottom, 16)
                }
                .refreshable { await reload() }
            }
        }
        .padding(.horizontal, wide ? 32 : 18)
        .padding(.top, wide ? 12 : 8)
    }

    @ViewBuilder private func emptyState(wide: Bool) -> some View {
        if let loadError {
            ContentUnavailableView {
                Label("Cannot open folder", systemImage: "exclamationmark.triangle")
            } description: {
                Text(loadError)
            } actions: {
                Button("Try again") { Task { await reload() } }.buttonStyle(.bordered)
            }
        } else if !loaded {
            ProgressView()
        } else if isRoot {
            let layout = wide
                ? AnyLayout(HStackLayout(spacing: 32))
                : AnyLayout(VStackLayout(spacing: 16))
            layout {
                if !typeSize.isAccessibilitySize {
                    InboxArtwork()
                        .frame(width: wide ? 246 : 148, height: wide ? 165 : 100)
                }
                VStack(alignment: wide ? .leading : .center, spacing: 12) {
                    VStack(alignment: wide ? .leading : .center, spacing: 5) {
                        Text("No files yet")
                            .font(.system(.title, design: .rounded, weight: .bold))
                            .accessibilityAddTraits(.isHeader)
                        Text("Completed transfers appear here.").font(.body).foregroundStyle(.secondary)
                    }
                    .multilineTextAlignment(wide ? .leading : .center)
                    Button { model.tab = .receive } label: {
                        Label("Go to Receive", systemImage: "arrow.down.left")
                            .padding(.horizontal, 8)
                    }
                    .buttonStyle(PeerPrimaryButtonStyle())
                    .fixedSize()
                    .padding(.top, 4)
                    .accessibilityIdentifier("inbox.receive")
                }
            }
        } else {
            ContentUnavailableView("This folder is empty", systemImage: "folder")
        }
    }

    private var searchBar: some View {
        HStack(spacing: 10) {
            Image(systemName: "magnifyingglass").foregroundStyle(.secondary).accessibilityHidden(true)
            TextField("Search this folder", text: $query)
                .frame(minHeight: 44)
                .focused($searchFocused)
                .autocorrectionDisabled()
                .textInputAutocapitalization(.never)
                .submitLabel(.search)
                .onSubmit { searchFocused = false }
                .accessibilityIdentifier("inbox.search")
            if !query.isEmpty {
                Button { query = "" } label: {
                    Image(systemName: "xmark.circle.fill").foregroundStyle(.secondary)
                        .frame(width: 44, height: 44)
                }
                .accessibilityLabel("Clear")
            }
        }
        .padding(.leading, 16)
        .padding(.trailing, 6)
        .frame(minHeight: 48)
        .peerCard(radius: 24)
        .overlay(RoundedRectangle(cornerRadius: 24, style: .continuous)
            .strokeBorder(Color.peerAccent.opacity(searchFocused ? 0.6 : 0), lineWidth: 1.5))
        .animation(.easeOut(duration: 0.18), value: searchFocused)
    }

    private func browser(files: [URL], wide: Bool, selectedFile: URL?) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            HStack(spacing: 8) {
                Text(search.isEmpty ? LocalizedStringKey("Contents") : LocalizedStringKey("Search results"))
                    .font(.headline).accessibilityAddTraits(.isHeader)
                Text(files.count, format: .number)
                    .font(.caption.bold().monospacedDigit())
                    .foregroundStyle(Color.peerAccent)
                    .padding(.horizontal, 9)
                    .padding(.vertical, 3)
                    .background(Color.peerAccent.opacity(0.12), in: Capsule())
            }
            .accessibilityElement(children: .combine)
            if files.isEmpty {
                ContentUnavailableView.search(text: search)
                    .frame(maxWidth: .infinity)
            } else {
                let columns = typeSize.isAccessibilitySize
                    ? [GridItem(.flexible())]
                    : [GridItem(.adaptive(minimum: wide ? 216 : 150), spacing: 12)]
                LazyVGrid(columns: columns, spacing: 12) {
                    ForEach(files, id: \.self) { item in
                        let info = FileInfo(item)
                        VStack(spacing: 0) {
                            if item.hasDirectoryPath {
                                NavigationLink {
                                    InboxView(model: model, directory: item)
                                } label: {
                                    tile(info, wide: wide)
                                }
                            } else {
                                Button {
                                    if wide { selected = item } else { presentation = .export(item) }
                                } label: {
                                    tile(info, wide: wide)
                                }
                                .accessibilityHint(wide ? Text("File details") : Text("Exports a copy"))
                                .accessibilityAddTraits(selectedFile == item ? .isSelected : [])
                            }
                            HStack(spacing: 4) {
                                Text(verbatim: info.subtitle)
                                    .font(.caption)
                                    .foregroundStyle(.secondary)
                                    .lineLimit(1)
                                Spacer(minLength: 0)
                                actionsMenu(item)
                            }
                            .padding(.leading, 14)
                        }
                        .buttonStyle(PeerPressableStyle())
                        .peerCard(radius: 22)
                        .overlay {
                            if selectedFile == item {
                                RoundedRectangle(cornerRadius: 22, style: .continuous)
                                    .strokeBorder(Color.peerAccent, lineWidth: 2)
                                    .allowsHitTesting(false)
                            }
                        }
                        .contentShape(.hoverEffect, RoundedRectangle(cornerRadius: 22, style: .continuous))
                        .hoverEffect(.lift)
                        .contextMenu { actions(item) }
                        .animation(.snappy(duration: 0.2), value: selectedFile)
                    }
                }
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .padding(.bottom, 4)
    }

    private func tile(_ info: FileInfo, wide: Bool) -> some View {
        VStack(alignment: .leading, spacing: 10) {
            FileThumbnail(info: info, height: wide ? 128 : 84)
            HStack(alignment: .firstTextBaseline, spacing: 5) {
                Text(verbatim: info.url.lastPathComponent)
                    .font(.subheadline.weight(.semibold))
                    .lineLimit(2)
                    .truncationMode(.middle)
                Spacer(minLength: 0)
                if info.url.hasDirectoryPath {
                    Image(systemName: "chevron.forward").font(.caption.bold()).foregroundStyle(.secondary)
                }
            }
            .padding(.horizontal, 5)
        }
        .padding(.horizontal, 8)
        .padding(.top, 8)
        .frame(maxWidth: .infinity, alignment: .leading)
        .multilineTextAlignment(.leading)
        .contentShape(Rectangle())
    }

    private func inspector(_ item: URL, compact: Bool) -> some View {
        let info = FileInfo(item)
        let values = try? item.resourceValues(forKeys: [.contentModificationDateKey])
        let canPreview = !item.hasDirectoryPath && QLPreviewController.canPreview(item as NSURL)
        return VStack(alignment: .leading, spacing: 12) {
            HStack {
                Text("File details").font(.headline).accessibilityAddTraits(.isHeader)
                    .foregroundStyle(.secondary)
                Spacer()
                if compact { actionsMenu(item) }
            }
            VStack(alignment: .leading, spacing: 16) {
                if canPreview {
                    Button { presentation = .preview(item) } label: {
                        FileThumbnail(info: info, height: compact ? 160 : 212)
                            .overlay(alignment: .bottomTrailing) {
                                Label("Preview", systemImage: "eye")
                                    .font(.caption.weight(.semibold))
                                    .padding(.horizontal, 10)
                                    .frame(minHeight: 32)
                                    .peerGlass(in: Capsule())
                                    .padding(10)
                            }
                    }
                    .buttonStyle(.plain)
                    .accessibilityLabel("Preview")
                } else {
                    FileThumbnail(info: info, height: compact ? 100 : 146)
                }
                Text(verbatim: item.lastPathComponent)
                    .font(.system(.title3, design: .rounded, weight: .bold))
                    .textSelection(.enabled)
                    .accessibilityIdentifier("inbox.selection")
                VStack(spacing: 10) {
                    detail("Kind", info.kind)
                    if let size = info.size { detail("Size", size) }
                    if let date = values?.contentModificationDate {
                        detail("Modified", date.formatted(date: .abbreviated, time: .shortened))
                    }
                    detail("Location", isRoot ? String(localized: "Inbox") : directory.lastPathComponent)
                }
                .font(.subheadline)
                .padding(14)
                .peerWell()
                VStack(spacing: 10) {
                    Button { presentation = .export(item) } label: {
                        Label("Export…", systemImage: "square.and.arrow.up")
                    }
                    .buttonStyle(PeerPrimaryButtonStyle())
                    Button { send(item) } label: {
                        Label("Send with Peerline", systemImage: "paperplane.fill")
                    }
                    .buttonStyle(PeerSecondaryButtonStyle())
                    .disabled(model.importing || model.sender.active)
                }
            }
            .padding(16)
            .peerCard()
        }
        .padding(.bottom, 4)
    }

    private func detail(_ key: LocalizedStringKey, _ value: String) -> some View {
        LabeledContent { Text(verbatim: value).foregroundStyle(.primary) } label: {
            Text(key).foregroundStyle(.secondary)
        }
    }

    @ViewBuilder private func actions(_ item: URL) -> some View {
        Button("Send with Peerline", systemImage: "paperplane") { send(item) }
            .disabled(model.importing || model.sender.active)
        Button("Export…", systemImage: "square.and.arrow.up") { presentation = .export(item) }
        if !item.hasDirectoryPath, QLPreviewController.canPreview(item as NSURL) {
            Button("Preview", systemImage: "eye") { presentation = .preview(item) }
        }
    }

    private func actionsMenu(_ item: URL) -> some View {
        Menu {
            actions(item)
        } label: {
            Image(systemName: "ellipsis")
                .font(.footnote.weight(.bold))
                .foregroundStyle(Color.peerAccent)
                .frame(width: 30, height: 30)
                .background(Color.peerAccent.opacity(0.1), in: Circle())
                .frame(width: 44, height: 44)
                .contentShape(Rectangle())
        }
        .accessibilityLabel("File actions")
        .accessibilityValue(Text(verbatim: item.lastPathComponent))
        .accessibilityIdentifier("actions." + item.lastPathComponent)
    }

    private func send(_ item: URL) {
        model.add([item])
        model.tab = .send
    }

    private struct ReloadKey: Equatable {
        let isActive: Bool
        let revision: Int
    }

    @MainActor private func reload() async {
        let token = UUID()
        latestReload = token
        let folder = directory
        do {
            let contents = try await Task.detached(priority: .userInitiated) {
                try FileStore.entries(in: folder, includeHidden: true)
            }.value
            guard latestReload == token, !Task.isCancelled else { return }
            items = contents
            loadError = nil
            if contents.isEmpty { query = "" }
        } catch {
            guard latestReload == token, !Task.isCancelled else { return }
            items = []
            loadError = error.localizedDescription
        }
        loaded = true
    }
}

private struct FileInfo {
    let url: URL
    let kind: String
    let symbol: String
    let color: Color
    let size: String?

    init(_ url: URL) {
        self.url = url
        let type = url.hasDirectoryPath ? UTType.folder : UTType(filenameExtension: url.pathExtension)
        if url.hasDirectoryPath { kind = String(localized: "Folder") }
        else {
            kind = type?.localizedDescription ?? (url.pathExtension.isEmpty ? String(localized: "File") : url.pathExtension.uppercased())
        }
        if !url.hasDirectoryPath, let bytes = try? url.resourceValues(forKeys: [.fileSizeKey]).fileSize {
            size = Int64(bytes).formatted(.byteCount(style: .file, spellsOutZero: false))
        } else { size = nil }
        switch type {
        case let t? where t.conforms(to: .directory): (symbol, color) = ("folder.fill", .peerAccent)
        case let t? where t.conforms(to: .image): (symbol, color) = ("photo", .purple)
        case let t? where t.conforms(to: .movie): (symbol, color) = ("film", .indigo)
        case let t? where t.conforms(to: .audio): (symbol, color) = ("waveform", .pink)
        case let t? where t.conforms(to: .pdf): (symbol, color) = ("doc.richtext", .red)
        case let t? where t.conforms(to: .archive): (symbol, color) = ("doc.zipper", .orange)
        case let t? where t.conforms(to: .sourceCode): (symbol, color) = ("chevron.left.forwardslash.chevron.right", .blue)
        case let t? where t.conforms(to: .text): (symbol, color) = ("doc.text", .peerAccent)
        default: (symbol, color) = ("doc", .secondary)
        }
    }

    var subtitle: String { size.map { "\(kind) · \($0)" } ?? kind }
}

// Request an actual preview only while the item is visible; the type icon
// remains available for empty, damaged or unsupported files.
private struct FileThumbnail: View {
    let info: FileInfo
    let height: CGFloat
    @Environment(\.displayScale) private var scale
    @State private var image: UIImage?

    var body: some View {
        ZStack {
            if let image {
                Image(uiImage: image).resizable().scaledToFit()
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                    .shadow(color: .black.opacity(0.12), radius: 6, y: 2)
                    .padding(8)
                    .transition(.opacity)
            } else {
                Image(systemName: info.symbol)
                    .symbolRenderingMode(.hierarchical)
                    .font(.system(size: min(52, height * 0.38), weight: .regular))
                    .foregroundStyle(info.color)
            }
        }
        .frame(maxWidth: .infinity)
        .frame(height: height)
        .background {
            RoundedRectangle(cornerRadius: 15, style: .continuous)
                .fill(LinearGradient(colors: [info.color.opacity(0.16), info.color.opacity(0.06)],
                                     startPoint: .topLeading, endPoint: .bottomTrailing))
        }
        .clipShape(RoundedRectangle(cornerRadius: 15, style: .continuous))
        .accessibilityHidden(true)
        .task(id: info.url) {
            image = nil
            guard !info.url.hasDirectoryPath else { return }
            let request = QLThumbnailGenerator.Request(fileAt: info.url,
                size: CGSize(width: height * 2, height: height), scale: min(scale, 2),
                representationTypes: .thumbnail)
            let result = await withTaskCancellationHandler {
                try? await QLThumbnailGenerator.shared.generateBestRepresentation(for: request)
            } onCancel: {
                QLThumbnailGenerator.shared.cancel(request)
            }
            if !Task.isCancelled { withAnimation(.easeOut(duration: 0.2)) { image = result?.uiImage } }
        }
    }
}

struct FileRow: View {
    let item: URL
    var body: some View {
        let info = FileInfo(item)
        HStack(spacing: 12) {
            Image(systemName: info.symbol)
                .font(.system(size: 18, weight: .semibold))
                .symbolRenderingMode(.hierarchical)
                .foregroundStyle(info.color).frame(width: 44, height: 44)
                .background(info.color.opacity(0.12), in: .rect(cornerRadius: 12, style: .continuous))
                .accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 4) {
                Text(verbatim: item.lastPathComponent)
                    .font(.subheadline.weight(.semibold)).foregroundStyle(.primary)
                    .lineLimit(2).truncationMode(.middle)
                Text(verbatim: info.subtitle).font(.caption).foregroundStyle(.secondary)
            }
            .multilineTextAlignment(.leading)
        }
    }
}
private struct InboxArtwork: View {
    var body: some View {
        Canvas { context, size in
            let scale = min(size.width / 125, size.height / 84)
            context.scaleBy(x: scale, y: scale)
            let teal = Color.peerMint
            let paper = Color(red: 0.10, green: 0.26, blue: 0.28)
            for (offset, angle) in [(CGFloat(-19), CGFloat(-14)), (CGFloat(0), CGFloat(0)), (CGFloat(17), CGFloat(12))] {
                var sheet = context
                sheet.translateBy(x: 62 + offset, y: 39)
                sheet.rotate(by: .degrees(Double(angle)))
                let outline = Path(roundedRect: CGRect(x: -19, y: -28, width: 38, height: 52), cornerRadius: 5)
                sheet.fill(outline, with: .color(paper))
                sheet.stroke(outline, with: .color(teal.opacity(0.88)), lineWidth: 1.2)
                var lines = Path()
                for (y, width) in [(-16, 13), (-10, 22), (-4, 18)] {
                    lines.move(to: CGPoint(x: -12, y: y))
                    lines.addLine(to: CGPoint(x: -12 + width, y: y))
                }
                sheet.stroke(lines, with: .color(teal.opacity(0.72)), style: StrokeStyle(lineWidth: 1.5, lineCap: .round))
            }
            var tray = Path()
            tray.move(to: CGPoint(x: 24, y: 45))
            tray.addLine(to: CGPoint(x: 48, y: 45))
            tray.addQuadCurve(to: CGPoint(x: 58, y: 53), control: CGPoint(x: 51, y: 53))
            tray.addLine(to: CGPoint(x: 67, y: 53))
            tray.addQuadCurve(to: CGPoint(x: 77, y: 45), control: CGPoint(x: 74, y: 53))
            tray.addLine(to: CGPoint(x: 101, y: 45))
            tray.addLine(to: CGPoint(x: 97, y: 67))
            tray.addQuadCurve(to: CGPoint(x: 91, y: 72), control: CGPoint(x: 96, y: 72))
            tray.addLine(to: CGPoint(x: 34, y: 72))
            tray.addQuadCurve(to: CGPoint(x: 28, y: 67), control: CGPoint(x: 29, y: 72))
            tray.closeSubpath()
            context.fill(tray, with: .linearGradient(
                Gradient(colors: [Color(red: 0.10, green: 0.43, blue: 0.42), Color(red: 0.04, green: 0.20, blue: 0.23)]),
                startPoint: CGPoint(x: 28, y: 42), endPoint: CGPoint(x: 85, y: 74)))
            context.stroke(tray, with: .color(teal.opacity(0.84)), lineWidth: 1.25)
        }
        .background(PeerHeroBackground())
        .clipShape(RoundedRectangle(cornerRadius: 24, style: .continuous))
        .overlay(RoundedRectangle(cornerRadius: 24, style: .continuous).strokeBorder(Color.white.opacity(0.08), lineWidth: 1))
        .shadow(color: Color(red: 0.02, green: 0.2, blue: 0.2).opacity(0.25), radius: 18, y: 10)
        .accessibilityHidden(true)
    }
}

private enum FilePresentation: Identifiable, Hashable {
    case preview(URL)
    case export(URL)
    var id: Self { self }
}

private struct FilePreview: UIViewControllerRepresentable {
    let url: URL

    final class Coordinator: NSObject, QLPreviewControllerDataSource {
        let url: URL
        init(url: URL) { self.url = url }
        func numberOfPreviewItems(in controller: QLPreviewController) -> Int { 1 }
        func previewController(_ controller: QLPreviewController, previewItemAt index: Int) -> any QLPreviewItem {
            url as NSURL
        }
    }

    func makeCoordinator() -> Coordinator { Coordinator(url: url) }
    func makeUIViewController(context: Context) -> QLPreviewController {
        let controller = QLPreviewController()
        controller.dataSource = context.coordinator
        return controller
    }
    func updateUIViewController(_ controller: QLPreviewController, context: Context) {}
}

private struct ExportPicker: UIViewControllerRepresentable {
    let url: URL
    func makeUIViewController(context: Context) -> UIDocumentPickerViewController {
        UIDocumentPickerViewController(forExporting: [url], asCopy: true)
    }
    func updateUIViewController(_ viewController: UIDocumentPickerViewController, context: Context) {}
}

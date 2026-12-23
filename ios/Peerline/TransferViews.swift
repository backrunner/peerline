import SwiftUI
import UniformTypeIdentifiers

struct SendView: View {
    @ObservedObject var model: AppModel
    @ObservedObject var transfer: TransferModel
    @State private var picker = false
    @State private var pickingFolder = false
    @State private var showingAll = false
    @State private var unfocusedSize: CGSize = .zero
    @Environment(\.dynamicTypeSize) private var typeSize
    @FocusState private var focus: Field?

    private enum Field { case target, code }

    private var ready: Bool {
        !model.importing && !model.selection.isEmpty &&
        !model.target.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty &&
        !model.code.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
    }

    var body: some View {
        GeometryReader { geometry in
            // A keyboard changes the visible height without rotating the window.
            let layoutSize = focus != nil && unfocusedSize.width == geometry.size.width ? unfocusedSize : geometry.size
            let metrics = TransferPageMetrics(size: layoutSize, typeSize: typeSize)
            ScrollView {
                VStack(alignment: .leading, spacing: metrics.gap) {
                    TransferPageBanner(
                        transfer: transfer,
                        subtitle: transfer.active ? Text("To \(model.target)") : Text("Use the pairing details from the receiving device."),
                        minimumHeight: metrics.bannerHeight(compact: focus != nil || transfer.active)
                    )
                    TransferStatus(transfer: transfer, viewportHeight: geometry.size.height)
                    if metrics.wide && !transfer.active {
                        HStack(alignment: .top, spacing: metrics.gap) {
                            VStack(alignment: .leading, spacing: metrics.gap) {
                                receiverCard
                                desktopReceiver(expanded: true)
                            }
                            .frame(maxWidth: .infinity, alignment: .leading)
                            selectionActions
                                .frame(maxWidth: .infinity)
                        }
                    } else {
                        if !transfer.active { receiverCard.transition(.peerCard) }
                        selectionActions
                        if !transfer.active { desktopReceiver(expanded: metrics.roomy).transition(.peerCard) }
                    }
                }
                .animation(.snappy(duration: 0.35), value: transfer.phase)
                .animation(.snappy(duration: 0.35), value: transfer.issue)
                .animation(.snappy(duration: 0.35), value: model.selection)
                .frame(maxWidth: 1120)
                .padding(.horizontal, metrics.margin)
                .padding(.vertical, 10)
                .frame(maxWidth: .infinity)
            }
            .onChange(of: geometry.size, initial: true) { _, size in
                if focus == nil { unfocusedSize = size }
            }
        }
        .background(Color.peerCanvas.ignoresSafeArea())
        .navigationTitle("Send")
        .toolbar(.hidden, for: .navigationBar)
        .scrollDismissesKeyboard(.interactively)
        .fileImporter(isPresented: $picker, allowedContentTypes: pickingFolder ? [.folder] : [.data], allowsMultipleSelection: true) { result in
            do { model.add(try result.get()) }
            catch let error as NSError where error.domain == NSCocoaErrorDomain && error.code == NSUserCancelledError {}
            catch { model.fileError = error.localizedDescription }
        }
    }

    private var selectionActions: some View {
        VStack(alignment: .leading, spacing: 12) {
            filesCard
            if !transfer.active {
                PrimaryAction(title: "Send files", icon: "paperplane.fill", enabled: ready) {
                    focus = nil
                    model.send()
                }
                .accessibilityIdentifier("send.start")
                .sensoryFeedback(.impact(weight: .medium), trigger: transfer.active) { _, active in active }
            }
        }
    }

    @ViewBuilder private func desktopReceiver(expanded: Bool) -> some View {
        if expanded {
            VStack(alignment: .leading, spacing: 14) {
                SectionTitle(title: "Receiving on a computer?", systemImage: "terminal")
                desktopReceiverInstructions
            }
            .padding(20)
            .peerCard()
        } else {
            DisclosureGroup {
                VStack(alignment: .leading, spacing: 12) {
                    desktopReceiverInstructions
                }
                .padding(.top, 12)
            } label: {
                Label("Receiving on a computer?", systemImage: "terminal")
                    .font(.subheadline.weight(.medium))
                    .foregroundStyle(.primary)
            }
            .tint(.secondary)
            .padding(.horizontal, 16)
            .padding(.vertical, 6)
            .frame(minHeight: 52)
            .peerCard(radius: PeerRadius.control + 2)
        }
    }

    @ViewBuilder private var desktopReceiverInstructions: some View {
        Text("In a terminal on the receiving computer, run the command below to get its name and pairing code.")
            .font(.subheadline)
            .foregroundStyle(.secondary)
            .frame(maxWidth: .infinity, alignment: .leading)
        TerminalCommand(value: "peerline recv", identifier: "send.command")
    }

    private var receiverCard: some View {
        let shape = RoundedRectangle(cornerRadius: PeerRadius.well, style: .continuous)
        return VStack(alignment: .leading, spacing: 14) {
            SectionTitle(title: "Receiver", systemImage: "dot.radiowaves.left.and.right")
            VStack(spacing: 0) {
                input("Name or IP address", value: $model.target, icon: "network", field: .target, id: "send.target")
                Divider().padding(.leading, typeSize.isAccessibilitySize ? 14 : 58)
                input("Pairing code", value: $model.code, icon: "key.fill", field: .code, id: "send.code")
            }
            .peerWell()
            .overlay(shape.strokeBorder(Color.peerAccent.opacity(focus == nil ? 0 : 0.6), lineWidth: 1.5))
            .animation(.easeOut(duration: 0.18), value: focus)
        }
        .padding(20)
        .peerCard()
    }

    private func input(_ title: LocalizedStringKey, value: Binding<String>, icon: String, field: Field, id: String) -> some View {
        HStack(spacing: 12) {
            if !typeSize.isAccessibilitySize {
                Image(systemName: icon)
                    .font(.subheadline.weight(.semibold))
                    .foregroundStyle(focus == field ? Color.peerOnAccent : .secondary)
                    .frame(width: 32, height: 32)
                    .background(focus == field ? AnyShapeStyle(Color.peerAccentFill) : AnyShapeStyle(Color.primary.opacity(0.06)),
                                in: RoundedRectangle(cornerRadius: 10, style: .continuous))
                    .accessibilityHidden(true)
            }
            ZStack(alignment: .leading) {
                if value.wrappedValue.isEmpty {
                    Text(title)
                        .foregroundStyle(Color(uiColor: .placeholderText))
                        .lineLimit(1)
                        .accessibilityHidden(true)
                        .allowsHitTesting(false)
                }
                TextField(title, text: value, prompt: Text(verbatim: " "))
                    .textFieldStyle(.plain)
                    .font(field == .code ? .body.monospaced().weight(.medium) : .body.weight(.medium))
                    .keyboardType(.asciiCapable)
                    .textInputAutocapitalization(.never)
                    .autocorrectionDisabled()
                    .focused($focus, equals: field)
                    .submitLabel(field == .target ? .next : .done)
                    .onSubmit { focus = field == .target ? .code : nil }
                    .accessibilityLabel(Text(title))
                    .accessibilityIdentifier(id)
            }
            if !value.wrappedValue.isEmpty {
                Button { value.wrappedValue = "" } label: {
                    Image(systemName: "xmark.circle.fill")
                        .symbolRenderingMode(.hierarchical)
                        .foregroundStyle(.secondary)
                        .frame(width: 44, height: 44)
                }
                .buttonStyle(.plain)
                .transition(.scale.combined(with: .opacity))
                .accessibilityLabel("Clear")
                .accessibilityIdentifier(id + ".clear")
            }
        }
        .padding(.leading, 12)
        .padding(.trailing, 4)
        .frame(minHeight: 58)
        .contentShape(Rectangle())
        .onTapGesture { focus = field }
        .animation(.snappy(duration: 0.2), value: value.wrappedValue.isEmpty)
    }

    private var filesCard: some View {
        VStack(alignment: .leading, spacing: 14) {
            HStack(spacing: 8) {
                SectionTitle(title: "Files", systemImage: "doc.on.doc.fill")
                if !model.selection.isEmpty {
                    Text(model.selection.count, format: .number)
                        .font(.caption.bold().monospacedDigit())
                        .foregroundStyle(Color.peerAccent)
                        .padding(.horizontal, 9)
                        .padding(.vertical, 3)
                        .background(Color.peerAccent.opacity(0.12), in: Capsule())
                        .contentTransition(.numericText(value: Double(model.selection.count)))
                }
                Spacer(minLength: 0)
            }
            if !model.selection.isEmpty {
                let visible = Array(model.selection.prefix(showingAll ? model.selection.count : 3))
                VStack(spacing: 0) {
                    ForEach(visible, id: \.self) { item in
                        HStack(spacing: 6) {
                            FileRow(item: item)
                            Spacer(minLength: 0)
                            if !transfer.active {
                                Button(role: .destructive) { model.remove(item) } label: {
                                    Image(systemName: "xmark")
                                        .font(.caption.weight(.bold))
                                        .foregroundStyle(.secondary)
                                        .frame(width: 28, height: 28)
                                        .background(Color.primary.opacity(0.06), in: Circle())
                                        .frame(width: 44, height: 44)
                                        .contentShape(Rectangle())
                                }
                                .buttonStyle(.plain)
                                .disabled(model.importing)
                                .accessibilityLabel(Text("Remove \(item.lastPathComponent)"))
                            }
                        }
                        .padding(.vertical, 8)
                        .padding(.leading, 10)
                        .padding(.trailing, 2)
                        .transition(.opacity.combined(with: .move(edge: .top)))
                        if item != visible.last {
                            Divider().padding(.leading, 66)
                        }
                    }
                }
                .peerWell()
                if model.selection.count > 3 {
                    Button {
                        withAnimation(.snappy) { showingAll.toggle() }
                    } label: {
                        Label(showingAll ? "Show fewer" : "Show all files", systemImage: showingAll ? "chevron.up" : "chevron.down")
                            .font(.subheadline.weight(.semibold))
                            .foregroundStyle(Color.peerAccent)
                            .frame(minHeight: 44)
                    }
                }
            }
            if model.importing {
                HStack(spacing: 12) { ProgressView().tint(Color.peerAccent); Text("Updating files…") }
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
                    .frame(maxWidth: .infinity, minHeight: 48)
                    .peerWell()
            } else if !transfer.active {
                let layout = typeSize.isAccessibilitySize
                    ? AnyLayout(VStackLayout(spacing: 10))
                    : AnyLayout(HStackLayout(alignment: .top, spacing: 10))
                layout {
                    pickerButton(folder: false)
                    pickerButton(folder: true)
                }
            }
        }
        .padding(20)
        .peerCard()
    }

    private func pickerButton(folder: Bool) -> some View {
        let empty = model.selection.isEmpty
        let shape = RoundedRectangle(cornerRadius: PeerRadius.well, style: .continuous)
        return Button {
            focus = nil
            pickingFolder = folder
            picker = true
        } label: {
            Group {
                if empty {
                    VStack(alignment: .leading, spacing: 12) {
                        Image(systemName: folder ? "folder.fill.badge.plus" : "doc.fill.badge.plus")
                            .font(.title3.weight(.semibold))
                            .symbolRenderingMode(.hierarchical)
                            .frame(width: 46, height: 46)
                            .background(Color.peerAccent.opacity(0.12), in: Circle())
                            .accessibilityHidden(true)
                        Text(folder ? "Choose folders" : "Choose files")
                            .font(.subheadline.weight(.semibold))
                            .fixedSize(horizontal: false, vertical: true)
                    }
                    .padding(14)
                    .frame(maxWidth: .infinity, minHeight: 112, alignment: .leading)
                    .background(Color.peerAccent.opacity(0.05), in: shape)
                    .overlay(shape.strokeBorder(Color.peerAccent.opacity(0.35), style: StrokeStyle(lineWidth: 1.25, dash: [5, 4])))
                } else {
                    Label(folder ? "Choose folders" : "Choose files", systemImage: folder ? "folder.badge.plus" : "plus")
                        .font(.subheadline.weight(.semibold))
                        .padding(.horizontal, 12)
                        .frame(maxWidth: .infinity, minHeight: 46)
                        .background(Color.peerAccent.opacity(0.1), in: shape)
                }
            }
            .foregroundStyle(Color.peerAccent)
            .contentShape(shape)
        }
        .buttonStyle(PeerPressableStyle())
        .accessibilityIdentifier(folder ? "send.chooseFolders" : "send.chooseFiles")
    }
}

struct ReceiveView: View {
    @ObservedObject var model: AppModel
    @ObservedObject var transfer: TransferModel

    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        GeometryReader { geometry in
            let metrics = TransferPageMetrics(size: geometry.size, typeSize: typeSize)
            ScrollView {
                VStack(alignment: .leading, spacing: metrics.gap) {
                    TransferPageBanner(
                        transfer: transfer,
                        subtitle: !transfer.active || transfer.listening ? Text("Keep Peerline open while waiting for files.") : nil,
                        minimumHeight: metrics.bannerHeight(compact: transfer.active && !transfer.listening)
                    )
                    TransferStatus(transfer: transfer, viewportHeight: geometry.size.height)
                    if metrics.wide && (!transfer.active || transfer.listening) {
                        HStack(alignment: .top, spacing: metrics.gap) {
                            VStack(alignment: .leading, spacing: metrics.gap) {
                                if !transfer.active {
                                    invitation
                                } else if transfer.listening && !transfer.name.isEmpty {
                                    pairing
                                }
                            }
                            .frame(maxWidth: .infinity, alignment: .leading)
                            VStack(alignment: .leading, spacing: metrics.gap) {
                                if transfer.listening && !transfer.name.isEmpty { addresses }
                                if !transfer.active || command != nil { desktopSender }
                                destination
                            }
                            .frame(maxWidth: .infinity, alignment: .leading)
                        }
                    } else {
                        if transfer.receipt != nil { destination }
                        if !transfer.active {
                            invitation.transition(.peerCard)
                        } else if transfer.listening && !transfer.name.isEmpty {
                            pairing.transition(.peerCard)
                            addresses.transition(.peerCard)
                        }
                        if !transfer.active || command != nil { desktopSender }
                        if !transfer.listening && transfer.receipt == nil { destination }
                    }
                }
                .animation(.snappy(duration: 0.35), value: transfer.phase)
                .animation(.snappy(duration: 0.35), value: transfer.active)
                .animation(.snappy(duration: 0.35), value: transfer.name)
                .animation(.snappy(duration: 0.35), value: transfer.issue)
                .frame(maxWidth: 1120)
                .padding(.horizontal, metrics.margin)
                .padding(.vertical, 10)
                .frame(maxWidth: .infinity)
            }
        }
        .background(Color.peerCanvas.ignoresSafeArea())
        .navigationTitle("Receive")
        .toolbar(.hidden, for: .navigationBar)
    }

    private var invitation: some View {
        VStack(alignment: .leading, spacing: 18) {
            HStack(alignment: .top, spacing: 14) {
                if !typeSize.isAccessibilitySize {
                    PeerIconBadge(systemImage: "qrcode.viewfinder", size: 48)
                }
                VStack(alignment: .leading, spacing: 6) {
                    Text("Pair this device")
                        .font(.system(.title2, design: .rounded, weight: .bold))
                        .accessibilityAddTraits(.isHeader)
                    Text("Generate a name and pairing code to share with the sender.")
                        .foregroundStyle(.secondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }
            ViewThatFits(in: .horizontal) {
                HStack(spacing: 8) { featureChips }
                VStack(alignment: .leading, spacing: 8) { featureChips }
            }
            PrimaryAction(title: "Start receiving", icon: "antenna.radiowaves.left.and.right") { model.receive() }
                .accessibilityIdentifier("receive.start")
        }
        .padding(22)
        .peerCard()
    }

    @ViewBuilder private var featureChips: some View {
        FeatureChip(title: "End-to-end encrypted", systemImage: "lock.fill")
        FeatureChip(title: "Verified on arrival", systemImage: "checkmark.seal.fill")
    }

    private var pairing: some View {
        VStack(alignment: .leading, spacing: 16) {
            HStack(spacing: 12) {
                PeerRadar()
                Text("Waiting for sender")
                    .font(.headline)
                    .accessibilityAddTraits(.isHeader)
                Spacer(minLength: 0)
            }
            VStack(spacing: 12) {
                CopyRow(title: "Name", value: transfer.name, identifier: "receive.name")
                DashedDivider()
                CopyRow(title: "Pairing code", value: transfer.code, identifier: "receive.code")
            }
            .padding(.leading, 16)
            .padding(.trailing, 8)
            .padding(.vertical, 12)
            .peerWell()
            Label {
                Group {
                    if transfer.registration == false {
                        Text("Name lookup is unavailable. Share a direct address and the pairing code.")
                    } else if transfer.registration == nil {
                        Text("Registering the receiver name…")
                    } else {
                        Text("Enter this name and code on the sending device.")
                    }
                }
                .fixedSize(horizontal: false, vertical: true)
            } icon: {
                Image(systemName: transfer.registration == false ? "exclamationmark.triangle.fill" : "info.circle.fill")
                    .foregroundStyle(transfer.registration == false ? Color.orange : Color.secondary)
            }
            .font(.footnote)
            .foregroundStyle(.secondary)
        }
        .padding(20)
        .peerCard()
    }

    private var addresses: some View {
        VStack(alignment: .leading, spacing: 14) {
            SectionTitle(title: "Direct addresses", systemImage: "network")
            if let primary = transfer.addresses.first {
                VStack(alignment: .leading, spacing: 0) {
                    CopyRow(title: nil, value: primary, identifier: "receive.address")
                    if transfer.addresses.count > 1 {
                        Divider().padding(.vertical, 4)
                        DisclosureGroup("More addresses") {
                            ForEach(transfer.addresses.dropFirst(), id: \.self) { address in
                                CopyRow(title: nil, value: address, identifier: "receive.address")
                            }
                        }
                        .tint(Color.peerAccent)
                        .padding(.vertical, 6)
                        .font(.subheadline.weight(.medium))
                    }
                }
                .padding(.leading, 14)
                .padding(.trailing, 6)
                .padding(.vertical, 4)
                .peerWell()
            } else {
                Text("Connect to Wi-Fi or a VPN to get a reachable address.")
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
            }
        }
        .padding(20)
        .peerCard()
    }

    private var desktopSender: some View {
        VStack(alignment: .leading, spacing: 12) {
            SectionTitle(title: "Send from a computer", systemImage: "terminal")
            if let command {
                Text("In your terminal, replace FILE with the path to your file or folder.")
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                TerminalCommand(value: command, identifier: "receive.command")
            } else {
                Text("Use the receiver name for NAME, its pairing code for CODE, and your file or folder path for FILE.")
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                TerminalCommand(value: "peerline send NAME CODE \"FILE\"", identifier: "receive.commandExample", copyable: false)
            }
        }
        .padding(20)
        .peerCard()
    }

    private var command: String? {
        guard transfer.listening, !transfer.code.isEmpty else { return nil }
        if transfer.registration == true, !transfer.name.isEmpty {
            return "peerline send \(transfer.name) \(transfer.code) \"FILE\""
        }
        guard let address = transfer.addresses.first else { return nil }
        return "peerline send \"\(address)\" \"FILE\" --code \(transfer.code)"
    }

    private var destination: some View {
        Button { model.tab = .inbox } label: {
            HStack(spacing: 14) {
                Image(systemName: "tray.full.fill")
                    .font(.title3.weight(.semibold))
                    .foregroundStyle(Color.peerOnAccent)
                    .frame(width: 46, height: 46)
                    .background(Color.peerAccentFill, in: RoundedRectangle(cornerRadius: 14, style: .continuous))
                    .accessibilityHidden(true)
                VStack(alignment: .leading, spacing: 2) {
                    Text("Save location").font(.caption.weight(.medium)).foregroundStyle(.secondary)
                    Text("Inbox").font(.headline)
                }
                Spacer(minLength: 8)
                Image(systemName: "chevron.right")
                    .font(.footnote.bold())
                    .foregroundStyle(.tertiary)
                    .flipsForRightToLeftLayoutDirection(true)
            }
            .padding(16)
            .contentShape(Rectangle())
            .peerCard()
        }
        .buttonStyle(PeerPressableStyle())
    }
}

private struct TransferPageMetrics {
    let size: CGSize
    let typeSize: DynamicTypeSize

    // Keep the task in reading order in a tall window. A landscape window has
    // enough lateral space for both halves to stay visible at the same time.
    var wide: Bool { size.width >= 740 && size.width > size.height && !typeSize.isAccessibilitySize }
    var roomy: Bool { size.width >= 740 && size.height >= 550 && !typeSize.isAccessibilitySize }
    var gap: CGFloat { roomy ? 18 : 14 }
    var margin: CGFloat { size.width >= 740 ? 28 : 16 }

    func bannerHeight(compact: Bool) -> CGFloat {
        if compact || size.height < 470 { return 92 }
        if roomy { return min(wide ? 225 : 290, size.height * 0.27) }
        return min(190, max(120, size.height * 0.23))
    }
}

extension AnyTransition {
    static var peerCard: AnyTransition {
        .asymmetric(insertion: .opacity.combined(with: .scale(scale: 0.97, anchor: .top)),
                    removal: .opacity)
    }
}

/// A command line set like a terminal so it reads as something to type elsewhere.
private struct TerminalCommand: View {
    let value: String
    let identifier: String
    var copyable = true

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 10) {
            Text(verbatim: "$")
                .font(.subheadline.monospaced().weight(.bold))
                .foregroundStyle(Color.peerMint)
                .accessibilityHidden(true)
            Text(verbatim: value)
                .font(.subheadline.monospaced())
                .foregroundStyle(.white.opacity(0.92))
                .textSelection(.enabled)
                .fixedSize(horizontal: false, vertical: true)
                .frame(maxWidth: .infinity, alignment: .leading)
                .accessibilityIdentifier(identifier)
            if copyable {
                CopyButton(value: value, onDark: true)
                    .alignmentGuide(.firstTextBaseline) { $0[VerticalAlignment.center] + 5 }
            }
        }
        .padding(.leading, 14)
        .padding(.trailing, copyable ? 4 : 14)
        .padding(.vertical, copyable ? 4 : 14)
        .frame(maxWidth: .infinity, minHeight: 52, alignment: .leading)
        .background(Color(red: 0.03, green: 0.085, blue: 0.10),
                    in: RoundedRectangle(cornerRadius: PeerRadius.well, style: .continuous))
        .overlay(RoundedRectangle(cornerRadius: PeerRadius.well, style: .continuous)
            .strokeBorder(Color.white.opacity(0.06), lineWidth: 1))
        .environment(\.colorScheme, .dark)
    }
}

private struct SectionTitle: View {
    let title: LocalizedStringKey
    var systemImage: String?
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        HStack(spacing: 10) {
            if let systemImage, !typeSize.isAccessibilitySize {
                PeerIconBadge(systemImage: systemImage, size: 30)
            }
            Text(title)
                .font(.headline)
                .accessibilityAddTraits(.isHeader)
        }
    }
}

private struct FeatureChip: View {
    let title: LocalizedStringKey
    let systemImage: String

    var body: some View {
        Label(title, systemImage: systemImage)
            .font(.caption.weight(.semibold))
            .foregroundStyle(.secondary)
            .padding(.horizontal, 10)
            .padding(.vertical, 6)
            .background(Color.primary.opacity(0.05), in: Capsule())
    }
}

private struct PrimaryAction: View {
    let title: LocalizedStringKey
    let icon: String
    var enabled = true
    let action: () -> Void

    var body: some View {
        Button(action: action) {
            Label(title, systemImage: icon)
        }
        .buttonStyle(PeerPrimaryButtonStyle())
        .disabled(!enabled)
    }
}

/// Rings that radiate from the receiver while it waits for a sender.
private struct PeerRadar: View {
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @State private var expand = false

    var body: some View {
        ZStack {
            if !reduceMotion {
                ForEach(0..<2) { ring in
                    Circle()
                        .stroke(Color.peerAccent.opacity(0.5), lineWidth: 1.5)
                        .scaleEffect(expand ? 1.45 : 0.85)
                        .opacity(expand ? 0 : 0.9)
                        .animation(.easeOut(duration: 2).repeatForever(autoreverses: false).delay(Double(ring)),
                                   value: expand)
                }
            }
            Image(systemName: "antenna.radiowaves.left.and.right")
                .font(.system(size: 14, weight: .bold))
                .foregroundStyle(Color.peerOnAccent)
                .frame(width: 32, height: 32)
                .background(Color.peerAccentFill, in: Circle())
        }
        .frame(width: 34, height: 34)
        .accessibilityHidden(true)
        .onAppear { expand = true }
    }
}

private struct DashedDivider: View {
    var body: some View {
        Line()
            .stroke(Color.primary.opacity(0.14), style: StrokeStyle(lineWidth: 1, dash: [4, 4]))
            .frame(height: 1)
            .accessibilityHidden(true)
    }

    private struct Line: Shape {
        func path(in rect: CGRect) -> Path {
            var path = Path()
            path.move(to: CGPoint(x: rect.minX, y: rect.midY))
            path.addLine(to: CGPoint(x: rect.maxX, y: rect.midY))
            return path
        }
    }
}

private struct CopyRow: View {
    let title: LocalizedStringKey?
    let value: String
    let identifier: String
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        if let title {
            ViewThatFits(in: .horizontal) {
                HStack(spacing: 8) {
                    VStack(alignment: .leading, spacing: 2) {
                        caption(title)
                        valueLabel.fixedSize(horizontal: true, vertical: false)
                    }
                    Spacer(minLength: 4)
                    CopyButton(value: value)
                }
                VStack(alignment: .leading, spacing: 2) {
                    HStack {
                        caption(title)
                        Spacer()
                        CopyButton(value: value)
                    }
                    valueLabel
                }
            }
        } else {
            HStack(spacing: 8) {
                valueLabel
                Spacer(minLength: 4)
                CopyButton(value: value)
            }
        }
    }

    private func caption(_ title: LocalizedStringKey) -> some View {
        Text(title)
            .font(.caption.weight(.semibold))
            .textCase(.uppercase)
            .tracking(0.6)
            .foregroundStyle(.secondary)
    }

    private var valueLabel: some View {
        Text(verbatim: value)
            .font(title == nil
                  ? .subheadline.monospaced()
                  : .system(.title3, design: .monospaced, weight: .semibold))
            .tracking(title == nil ? 0 : 0.5)
            // Keep a pairing code on one line so it reads as a single token.
            .lineLimit(title == nil || typeSize.isAccessibilitySize ? nil : 1)
            .minimumScaleFactor(title == nil ? 1 : 0.7)
            .textSelection(.enabled)
            .fixedSize(horizontal: false, vertical: true)
            .accessibilityIdentifier(identifier)
    }
}

private struct CopyButton: View {
    let value: String
    var onDark = false
    @State private var copied = false

    var body: some View {
        Button {
            UIPasteboard.general.setItems([[UTType.utf8PlainText.identifier: value]],
                options: [.localOnly: true, .expirationDate: Date().addingTimeInterval(60)])
            copied = true
        } label: {
            Image(systemName: copied ? "checkmark" : "doc.on.doc")
                .font(.subheadline.weight(.semibold))
                .foregroundStyle(onDark ? Color.peerMint : Color.peerAccent)
                .contentTransition(.symbolEffect(.replace))
                .frame(width: 36, height: 36)
                .background((onDark ? Color.white.opacity(0.08) : Color.peerAccent.opacity(0.1)), in: Circle())
                .frame(width: 44, height: 44)
                .contentShape(Circle())
        }
        .buttonStyle(PeerPressableStyle())
        .accessibilityLabel(copied ? Text("Copied") : Text("Copy"))
        .accessibilityValue(Text(verbatim: value))
        .sensoryFeedback(.success, trigger: copied) { _, copied in copied }
        .task(id: copied) {
            if copied {
                try? await Task.sleep(for: .seconds(2))
                copied = false
            }
        }
    }
}

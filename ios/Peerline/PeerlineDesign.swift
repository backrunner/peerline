import SwiftUI
import UIKit

// MARK: - Tokens

enum PeerRadius {
    static let card: CGFloat = 26
    static let control: CGFloat = 18
    static let well: CGFloat = 16
    static let icon: CGFloat = 12
}

private func dynamic(light: UIColor, dark: UIColor) -> Color {
    Color(UIColor { $0.userInterfaceStyle == .dark ? dark : light })
}

extension Color {
    static let peerMint = Color(red: 0.48, green: 0.97, blue: 0.82)
    static let peerInkGradient = LinearGradient(
        colors: [Color(red: 0.035, green: 0.13, blue: 0.17), Color(red: 0.06, green: 0.30, blue: 0.30)],
        startPoint: .bottomLeading, endPoint: .topTrailing
    )
    static let peerAccent = dynamic(
        light: UIColor(red: 0.02, green: 0.42, blue: 0.37, alpha: 1),
        dark: UIColor(red: 0.42, green: 0.93, blue: 0.81, alpha: 1))
    static let peerCanvas = dynamic(
        light: UIColor(red: 0.948, green: 0.958, blue: 0.955, alpha: 1),
        dark: UIColor(red: 0.031, green: 0.055, blue: 0.063, alpha: 1))
    static let peerSurface = dynamic(
        light: .white,
        dark: UIColor(red: 0.071, green: 0.106, blue: 0.118, alpha: 1))
    /// Recessed fill for fields, command lines and metric tiles inside a card.
    static let peerWell = dynamic(
        light: UIColor(red: 0.945, green: 0.958, blue: 0.955, alpha: 1),
        dark: UIColor(red: 0.039, green: 0.067, blue: 0.075, alpha: 1))
    static let peerHairline = dynamic(
        light: UIColor(white: 0, alpha: 0.07),
        dark: UIColor(white: 1, alpha: 0.075))
    /// Text and symbols drawn on top of the primary accent fill.
    static let peerOnAccent = dynamic(
        light: .white,
        dark: UIColor(red: 0.02, green: 0.11, blue: 0.12, alpha: 1))
    static let peerAccentFill = LinearGradient(
        colors: [
            dynamic(light: UIColor(red: 0.05, green: 0.52, blue: 0.45, alpha: 1),
                    dark: UIColor(red: 0.55, green: 0.98, blue: 0.86, alpha: 1)),
            dynamic(light: UIColor(red: 0.01, green: 0.33, blue: 0.31, alpha: 1),
                    dark: UIColor(red: 0.30, green: 0.82, blue: 0.71, alpha: 1)),
        ],
        startPoint: .top, endPoint: .bottom)
}

// MARK: - Surfaces

extension View {
    /// The elevated container used for every group of content.
    func peerCard(radius: CGFloat = PeerRadius.card) -> some View {
        modifier(PeerCardModifier(radius: radius))
    }

    /// A recessed area inside a card.
    func peerWell(radius: CGFloat = PeerRadius.well) -> some View {
        let shape = RoundedRectangle(cornerRadius: radius, style: .continuous)
        return background(Color.peerWell, in: shape)
            .overlay(shape.strokeBorder(Color.peerHairline, lineWidth: 0.75))
    }

    /// Liquid Glass where the system provides it, a material elsewhere.
    @ViewBuilder func peerGlass<S: Shape>(in shape: S, tint: Color? = nil, interactive: Bool = false) -> some View {
        if #available(iOS 26.0, *) {
            glassEffect(interactive ? Glass.regular.tint(tint).interactive() : Glass.regular.tint(tint), in: shape)
        } else {
            background(.ultraThinMaterial, in: shape)
                .overlay(shape.stroke(Color.white.opacity(0.16), lineWidth: 0.75))
        }
    }
}

private struct PeerCardModifier: ViewModifier {
    let radius: CGFloat
    @Environment(\.colorScheme) private var scheme

    func body(content: Content) -> some View {
        let shape = RoundedRectangle(cornerRadius: radius, style: .continuous)
        content
            .background {
                shape.fill(Color.peerSurface)
                    .shadow(color: .black.opacity(scheme == .dark ? 0 : 0.045), radius: 16, y: 6)
                    .shadow(color: .black.opacity(scheme == .dark ? 0 : 0.03), radius: 1, y: 1)
            }
            .overlay(shape.strokeBorder(Color.peerHairline, lineWidth: 1))
    }
}

// MARK: - Controls

struct PeerPrimaryButtonStyle: ButtonStyle {
    @Environment(\.isEnabled) private var enabled

    func makeBody(configuration: Configuration) -> some View {
        let shape = RoundedRectangle(cornerRadius: PeerRadius.control, style: .continuous)
        configuration.label
            .font(.headline)
            .foregroundStyle(enabled ? Color.peerOnAccent : Color.secondary)
            .padding(.horizontal, 16)
            .padding(.vertical, 12)
            .frame(maxWidth: .infinity, minHeight: 56)
            .background {
                if enabled {
                    shape.fill(Color.peerAccentFill)
                        .overlay(shape.strokeBorder(
                            LinearGradient(colors: [.white.opacity(0.35), .white.opacity(0)], startPoint: .top, endPoint: .bottom),
                            lineWidth: 1))
                        .shadow(color: Color.peerAccent.opacity(0.3), radius: 14, y: 7)
                } else {
                    shape.fill(Color.secondary.opacity(0.12))
                }
            }
            .contentShape(shape)
            .scaleEffect(configuration.isPressed ? 0.975 : 1)
            .brightness(configuration.isPressed ? -0.04 : 0)
            .animation(.spring(response: 0.28, dampingFraction: 0.62), value: configuration.isPressed)
            .animation(.easeOut(duration: 0.2), value: enabled)
    }
}

/// Tinted, lower-emphasis companion to the primary button.
struct PeerSecondaryButtonStyle: ButtonStyle {
    var fullWidth = true
    @Environment(\.isEnabled) private var enabled

    func makeBody(configuration: Configuration) -> some View {
        let shape = RoundedRectangle(cornerRadius: PeerRadius.control, style: .continuous)
        configuration.label
            .font(.subheadline.weight(.semibold))
            .foregroundStyle(enabled ? Color.peerAccent : Color.secondary)
            .padding(.horizontal, 16)
            .padding(.vertical, 10)
            .frame(maxWidth: fullWidth ? .infinity : nil, minHeight: 48)
            .background(Color.peerAccent.opacity(configuration.isPressed ? 0.16 : 0.1), in: shape)
            .contentShape(shape)
            .scaleEffect(configuration.isPressed ? 0.975 : 1)
            .animation(.spring(response: 0.28, dampingFraction: 0.62), value: configuration.isPressed)
    }
}

/// A gentle scale on press for custom tappable cards and tiles.
struct PeerPressableStyle: ButtonStyle {
    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .scaleEffect(configuration.isPressed ? 0.98 : 1)
            .opacity(configuration.isPressed ? 0.9 : 1)
            .animation(.spring(response: 0.25, dampingFraction: 0.7), value: configuration.isPressed)
    }
}

/// A small rounded-square badge that anchors a heading or row.
struct PeerIconBadge: View {
    let systemImage: String
    var tint: Color = .peerAccent
    var size: CGFloat = 34

    var body: some View {
        Image(systemName: systemImage)
            .font(.system(size: size * 0.45, weight: .semibold))
            .foregroundStyle(tint)
            .frame(width: size, height: size)
            .background(tint.opacity(0.12), in: RoundedRectangle(cornerRadius: size * 0.32, style: .continuous))
            .accessibilityHidden(true)
    }
}

/// A capsule with a live dot that summarises where a transfer is.
struct PeerStatusPill: View {
    let title: Text
    var live = false
    var onDark = false
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @State private var pulse = false

    var body: some View {
        let dot = onDark ? Color.peerMint : Color.peerAccent
        HStack(spacing: 7) {
            Circle()
                .fill(dot)
                .frame(width: 7, height: 7)
                .background {
                    if live && !reduceMotion {
                        Circle()
                            .fill(dot.opacity(0.5))
                            .scaleEffect(pulse ? 2.6 : 1)
                            .opacity(pulse ? 0 : 1)
                    }
                }
            title
                .font(.caption.weight(.semibold))
                .lineLimit(1)
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 5)
        .foregroundStyle(onDark ? Color.white.opacity(0.92) : Color.peerAccent)
        .background(onDark ? Color.white.opacity(0.12) : Color.peerAccent.opacity(0.1), in: Capsule())
        .overlay(Capsule().strokeBorder(onDark ? Color.white.opacity(0.14) : Color.clear, lineWidth: 0.75))
        .onAppear { startPulse() }
        .onChange(of: live) { _, _ in startPulse() }
    }

    private func startPulse() {
        pulse = false
        guard live && !reduceMotion else { return }
        withAnimation(.easeOut(duration: 1.6).repeatForever(autoreverses: false)) { pulse = true }
    }
}

// MARK: - Hero

/// Deep teal backdrop for the page banner and the live transfer panel.
struct PeerHeroBackground: View {
    var body: some View {
        ZStack {
            if #available(iOS 18.0, *) {
                MeshGradient(width: 3, height: 3, points: [
                    [0, 0], [0.55, 0], [1, 0],
                    [0, 0.5], [0.62, 0.42], [1, 0.55],
                    [0, 1], [0.45, 1], [1, 1],
                ], colors: [
                    Color(red: 0.04, green: 0.15, blue: 0.19), Color(red: 0.05, green: 0.22, blue: 0.25), Color(red: 0.08, green: 0.36, blue: 0.34),
                    Color(red: 0.03, green: 0.11, blue: 0.15), Color(red: 0.05, green: 0.23, blue: 0.25), Color(red: 0.10, green: 0.42, blue: 0.38),
                    Color(red: 0.02, green: 0.08, blue: 0.11), Color(red: 0.04, green: 0.15, blue: 0.18), Color(red: 0.06, green: 0.27, blue: 0.28),
                ])
            } else {
                Color.peerInkGradient
            }
            RadialGradient(colors: [Color.peerMint.opacity(0.22), .clear],
                           center: .topTrailing, startRadius: 0, endRadius: 320)
        }
    }
}

struct TransferPageBanner: View {
    @ObservedObject var transfer: TransferModel
    let subtitle: Text?
    let minimumHeight: CGFloat
    @Environment(\.dynamicTypeSize) private var typeSize
    @Environment(\.layoutDirection) private var layoutDirection

    private var compact: Bool { transfer.active && !transfer.listening }

    var body: some View {
        if compact {
            controls
        } else {
            let shape = RoundedRectangle(cornerRadius: PeerRadius.card + 4, style: .continuous)
            Group {
                if typeSize.isAccessibilitySize {
                    controls.padding(18)
                } else {
                    HStack(spacing: 0) {
                        heading
                            .padding(.leading, 22)
                            .padding(.vertical, 18)
                            .frame(maxWidth: .infinity, alignment: .leading)
                        Color.clear
                            .frame(maxWidth: .infinity)
                            .frame(height: minimumHeight)
                            .overlay {
                                LinkArtwork(role: transfer.role, live: transfer.listening)
                                    .scaleEffect(x: layoutDirection == .rightToLeft ? -1 : 1, y: 1)
                                    .opacity(transfer.active ? 0.7 : 1)
                            }
                            .overlay(alignment: .topTrailing) {
                                if transfer.active { stopButton.padding(12) }
                            }
                    }
                }
            }
            .foregroundStyle(.white)
            .background(PeerHeroBackground())
            .clipShape(shape)
            .overlay(shape.strokeBorder(Color.white.opacity(0.08), lineWidth: 1))
            .shadow(color: Color(red: 0.02, green: 0.2, blue: 0.2).opacity(0.22), radius: 18, y: 10)
        }
    }

    private var status: Text {
        if !transfer.active { return Text("Ready") }
        return Text(transfer.phase.title)
    }

    private var heading: some View {
        VStack(alignment: .leading, spacing: 8) {
            PeerStatusPill(title: status, live: transfer.active, onDark: !compact)
                .accessibilityHidden(true)
            Text(transfer.role == .send ? "Send" : "Receive")
                .font(.system(.largeTitle, design: .rounded, weight: .bold))
                .accessibilityAddTraits(.isHeader)
            if let subtitle {
                subtitle
                    .font(.subheadline)
                    .foregroundStyle(compact ? AnyShapeStyle(.secondary) : AnyShapeStyle(.white.opacity(0.8)))
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
    }

    private var controls: some View {
        let layout = typeSize.isAccessibilitySize
            ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8))
            : AnyLayout(HStackLayout(alignment: .top, spacing: 12))
        return layout {
            heading.frame(maxWidth: .infinity, alignment: .leading)
            if transfer.active { stopButton }
        }
    }

    private var stopButton: some View {
        Button(role: .destructive) { transfer.stop() } label: {
            Label("Stop", systemImage: "stop.fill")
                .font(.subheadline.weight(.semibold))
                .foregroundStyle(compact ? Color.red : Color.white)
                .padding(.horizontal, 16)
                .frame(minHeight: 44)
                .contentShape(Capsule())
                .peerGlass(in: Capsule(), tint: compact ? nil : Color.black.opacity(0.28), interactive: true)
        }
        .buttonStyle(PeerPressableStyle())
        .accessibilityLabel(transfer.role == .send ? Text("Cancel transfer") : Text("Stop"))
        .accessibilityIdentifier(transfer.role == .send ? "send.stop" : "receive.stop")
        .disabled(transfer.stopping)
    }
}

private struct LinkArtwork: View {
    let role: Role
    var live = false
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @Environment(\.scenePhase) private var scenePhase

    var body: some View {
        let animate = live && !reduceMotion && scenePhase == .active
        TimelineView(.animation(minimumInterval: 1.0 / 20, paused: !animate)) { timeline in
            Canvas { context, size in
                // Scale the paths independently of the stroke so they stay crisp in split view.
                func point(_ x: CGFloat, _ y: CGFloat) -> CGPoint {
                    CGPoint(x: (role == .send ? x : 1 - x) * size.width, y: y * size.height)
                }
                let fade = Gradient(colors: [.peerMint.opacity(0), .peerMint.opacity(0.42), .peerMint])
                let ink = GraphicsContext.Shading.linearGradient(fade, startPoint: point(0, 0.5),
                                                                 endPoint: point(1.08, 0.5))
                let tip = point(0.84, 0.51)
                // A soft bloom where every lane converges.
                // Keep the bloom inside the canvas so it never shows a clipped edge.
                let bloom = min(size.width, size.height) * 0.42
                    * min(1, min(tip.x, size.width - tip.x) / (min(size.width, size.height) * 0.42))
                context.fill(Path(ellipseIn: CGRect(x: tip.x - bloom, y: tip.y - bloom, width: bloom * 2, height: bloom * 2)),
                             with: .radialGradient(Gradient(colors: [.peerMint.opacity(0.28), .clear]),
                                                   center: tip, startRadius: 0, endRadius: bloom))
                let phase = timeline.date.timeIntervalSinceReferenceDate
                for index in -10...10 {
                    let lane = CGFloat(index) / 10
                    var path = Path()
                    path.move(to: point(-0.02, 0.68 + lane * 0.44))
                    path.addCurve(to: point(0.48, 0.46 + lane * 0.19),
                                  control1: point(0.18, 0.69 + lane * 0.55),
                                  control2: point(0.27, 0.39 + lane * 0.31))
                    path.addCurve(to: tip,
                                  control1: point(0.61, 0.51 + lane * 0.12),
                                  control2: point(0.73, 0.57 + lane * 0.02))
                    context.stroke(path, with: ink, lineWidth: index == 0 ? 2 : 0.85)
                    // While listening, small packets drift along alternate lanes.
                    if animate && index.isMultiple(of: 4) {
                        let t = CGFloat((phase / 2.4 + Double(index + 10) * 0.137).truncatingRemainder(dividingBy: 1))
                        let packet = path.trimmedPath(from: max(0, t - 0.06), to: t)
                        context.stroke(packet, with: .color(.white.opacity(0.85 * Double(t))),
                                       style: StrokeStyle(lineWidth: 2, lineCap: .round))
                    }
                }
                let offset = min(16, min(size.height, size.width) * 0.085)
                let base = tip.x + (role == .send ? -offset : offset)
                var head = Path()
                head.move(to: CGPoint(x: base, y: tip.y - offset))
                head.addLine(to: tip)
                head.addLine(to: CGPoint(x: base, y: tip.y + offset))
                context.stroke(head, with: .color(.white.opacity(0.95)),
                               style: StrokeStyle(lineWidth: 2.5, lineCap: .round, lineJoin: .round))
            }
        }
        .accessibilityHidden(true)
    }
}

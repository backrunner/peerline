import Charts
import SwiftUI

struct TransferStatus: View {
    @ObservedObject var transfer: TransferModel
    var viewportHeight: CGFloat? = nil

    var body: some View {
        if transfer.active && transfer.hasTransferProgress {
            TransferMonitor(transfer: transfer, viewportHeight: viewportHeight)
                .transition(.opacity.combined(with: .scale(scale: 0.98, anchor: .top)))
        } else if transfer.active && !transfer.listening && transfer.phase != .idle {
            HStack(spacing: 14) {
                ZStack {
                    Circle().fill(Color.peerAccent.opacity(0.12))
                    ProgressView().tint(Color.peerAccent)
                }
                .frame(width: 44, height: 44)
                VStack(alignment: .leading, spacing: 4) {
                    Text(transfer.phase.title)
                        .font(.headline)
                        .contentTransition(.opacity)
                    PhaseSteps(phase: transfer.phase, role: transfer.role)
                }
                Spacer(minLength: 0)
            }
            .padding(18)
            .peerCard()
            .accessibilityElement(children: .combine)
            .transition(.opacity)
        }

        if let issue = transfer.issue {
            HStack(alignment: .top, spacing: 12) {
                Image(systemName: "exclamationmark.triangle.fill")
                    .font(.headline)
                    .foregroundStyle(.white)
                    .frame(width: 34, height: 34)
                    .background(Color.red.gradient, in: RoundedRectangle(cornerRadius: 10, style: .continuous))
                Text(issue)
                    .font(.subheadline.weight(.medium))
                    .frame(maxWidth: .infinity, minHeight: 34, alignment: .leading)
                    .fixedSize(horizontal: false, vertical: true)
            }
            .padding(16)
            .background(Color.red.opacity(0.08), in: RoundedRectangle(cornerRadius: PeerRadius.card, style: .continuous))
            .overlay(RoundedRectangle(cornerRadius: PeerRadius.card, style: .continuous)
                .strokeBorder(Color.red.opacity(0.22), lineWidth: 1))
            .accessibilityElement(children: .combine)
            .accessibilityIdentifier("transfer.issue")
            .transition(.opacity.combined(with: .move(edge: .top)))
        }

        if let receipt = transfer.receipt {
            VStack(alignment: .leading, spacing: 16) {
                HStack(spacing: 12) {
                    Image(systemName: "checkmark")
                        .font(.headline.weight(.heavy))
                        .foregroundStyle(Color.peerOnAccent)
                        .frame(width: 38, height: 38)
                        .background(Color.peerAccentFill, in: Circle())
                        .shadow(color: Color.peerAccent.opacity(0.35), radius: 8, y: 3)
                        .accessibilityHidden(true)
                    Text(transfer.role == .send ? "Sent" : "Received")
                        .font(.system(.title3, design: .rounded, weight: .bold))
                        .accessibilityAddTraits(.isHeader)
                }
                ViewThatFits(in: .horizontal) {
                    HStack(alignment: .top, spacing: 10) { receiptMetrics(receipt) }
                    VStack(alignment: .leading, spacing: 10) { receiptMetrics(receipt) }
                }
                if receipt.speeds.samples.count >= 2, let average = receipt.speeds.average {
                    SpeedGraph(speeds: receipt.speeds, title: "Average speed", rate: average, isLive: false)
                        .padding(.top, 2)
                }
            }
            .padding(20)
            .frame(maxWidth: .infinity, alignment: .leading)
            .peerCard()
            .accessibilityElement(children: .contain)
            .accessibilityIdentifier("transfer.receipt")
            .transition(.opacity.combined(with: .scale(scale: 0.97, anchor: .top)))
        }
    }

    @ViewBuilder private func receiptMetrics(_ receipt: TransferReceipt) -> some View {
        receiptMetric("Files", value: receipt.files.formatted())
        receiptMetric("Size", value: receipt.bytes.formatted(.byteCount(style: .file)))
        if let elapsed = receipt.speeds.samples.last?.elapsed {
            let duration = Duration.seconds(elapsed).formatted(.time(pattern: .minuteSecond))
            receiptMetric("Elapsed time", value: duration)
        }
    }

    private func receiptMetric(_ title: LocalizedStringKey, value: String) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(title).font(.caption.weight(.medium)).foregroundStyle(.secondary)
            Text(verbatim: value)
                .font(.system(.headline, design: .rounded, weight: .semibold))
                .monospacedDigit()
        }
        .fixedSize(horizontal: false, vertical: true)
        .padding(.horizontal, 14)
        .padding(.vertical, 12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .peerWell(radius: 14)
        .accessibilityElement(children: .combine)
    }
}

private struct TransferMonitor: View {
    @ObservedObject var transfer: TransferModel
    let viewportHeight: CGFloat?

    @Environment(\.verticalSizeClass) private var verticalSizeClass
    @Environment(\.horizontalSizeClass) private var horizontalSizeClass
    @Environment(\.dynamicTypeSize) private var typeSize

    private var isFlowing: Bool {
        transfer.phase == .transferring && (transfer.speeds.samples.last?.bytesPerSecond ?? 0) > 0
    }

    var body: some View {
        Group {
            if typeSize.isAccessibilitySize {
                stackedPanels
            } else {
                ViewThatFits(in: .horizontal) {
                    HStack(spacing: 0) {
                        progressPanel(expanded: verticalSizeClass != .compact)
                            .frame(minWidth: verticalSizeClass == .compact ? 230 : 300,
                                   idealWidth: verticalSizeClass == .compact ? 270 : 340,
                                   maxWidth: verticalSizeClass == .compact ? 320 : 390)
                        chartPanel.frame(minWidth: verticalSizeClass == .compact ? 320 : 430)
                    }
                    stackedPanels
                }
            }
        }
        .peerCard()
        .clipShape(RoundedRectangle(cornerRadius: PeerRadius.card, style: .continuous))
    }

    private var stackedPanels: some View {
        VStack(alignment: .leading, spacing: 0) { progressPanel(expanded: false); chartPanel }
    }

    private func progressPanel(expanded: Bool) -> some View {
        VStack(alignment: .leading, spacing: expanded ? 14 : 8) {
            if expanded {
                phaseLabel
                percentage.font(.system(size: 52, weight: .bold, design: .rounded).monospacedDigit())
            } else {
                ViewThatFits(in: .horizontal) {
                    HStack(alignment: .firstTextBaseline) {
                        phaseLabel
                        Spacer(minLength: 12)
                        percentage
                    }
                    VStack(alignment: .leading, spacing: 6) { phaseLabel; percentage }
                }
                .font(.system(.title2, design: .rounded, weight: .bold).monospacedDigit())
            }
            FlowRail(role: transfer.role, progress: transfer.fraction ?? 0, flowing: isFlowing)
                .frame(height: railHeight(expanded: expanded))
                .accessibilityHidden(true)
            ViewThatFits(in: .horizontal) {
                HStack(alignment: .firstTextBaseline) {
                    byteCount.fixedSize()
                    Spacer(minLength: 10)
                    elapsedTime
                }
                VStack(alignment: .leading, spacing: 4) { byteCount; elapsedTime }
            }
            .font(.footnote.monospacedDigit())
            .foregroundStyle(.white.opacity(0.85))
        }
        .foregroundStyle(.white)
        .padding(20)
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .leading)
        .background(PeerHeroBackground())
    }

    private func railHeight(expanded: Bool) -> CGFloat {
        if expanded { return min(185, max(100, (viewportHeight ?? 800) * 0.16)) }
        if verticalSizeClass == .compact { return 44 }
        return horizontalSizeClass == .regular ? 78 : 66
    }

    @ViewBuilder private var byteCount: some View {
        if transfer.total > 0 {
            Text("\(transfer.moved.formatted(.byteCount(style: .file))) / \(transfer.total.formatted(.byteCount(style: .file)))")
                .fixedSize(horizontal: false, vertical: true)
        }
    }

    @ViewBuilder private var elapsedTime: some View {
        if let elapsed = transfer.speeds.samples.last?.elapsed {
            let duration = Duration.seconds(elapsed)
            Label {
                Text(verbatim: duration.formatted(.time(pattern: .minuteSecond)))
            } icon: { Image(systemName: "timer") }
            .fixedSize()
            .accessibilityLabel("Elapsed time")
            .accessibilityValue(duration.formatted(.units(allowed: [.minutes, .seconds], width: .wide)))
        }
    }

    private var chartPanel: some View {
        SpeedGraph(speeds: transfer.speeds,
                   title: transfer.phase == .transferring ? "Transfer speed" : "Average speed",
                   rate: transfer.phase == .transferring ? transfer.speeds.samples.last?.bytesPerSecond : transfer.speeds.average,
                   isLive: true, viewportHeight: viewportHeight)
            .padding(20)
    }

    private var phaseLabel: some View {
        Label {
            Text(transfer.phase.title).font(.headline)
        } icon: {
            Image(systemName: transfer.role == .send ? "arrow.up.right" : "arrow.down.left")
                .font(.caption.weight(.heavy))
                .foregroundStyle(Color(red: 0.02, green: 0.12, blue: 0.13))
                .frame(width: 24, height: 24)
                .background(Color.peerMint, in: Circle())
        }
        .fixedSize(horizontal: false, vertical: true)
    }

    @ViewBuilder private var percentage: some View {
        if let fraction = transfer.fraction {
            Text(fraction.formatted(.percent.precision(.fractionLength(0)).rounded(rule: .down)))
                .contentTransition(.numericText(value: fraction))
                .animation(.snappy, value: fraction)
                .accessibilityLabel("Progress")
                .accessibilityValue(fraction.formatted(.percent))
                .accessibilityIdentifier("transfer.progress")
        }
    }
}

/// The rail fills from the sending side. Light travels only inside bytes
/// already accounted for and stops as soon as a sampling interval is idle.
private struct FlowRail: View {
    let role: Role
    let progress: Double
    let flowing: Bool
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @Environment(\.scenePhase) private var scenePhase

    var body: some View {
        let animate = flowing && !reduceMotion && scenePhase == .active
        TimelineView(.animation(minimumInterval: 1.0 / 24, paused: !animate)) { timeline in
            Canvas { context, size in
                let inset: CGFloat = 5
                let span = max(size.width - 2 * inset, 1)
                let mid = size.height / 2
                // Every lane joins the same two endpoints. The lit length is
                // proportional to the archive bytes confirmed by the engine.
                if role == .receive {
                    context.translateBy(x: size.width, y: 0)
                    context.scaleBy(x: -1, y: 1)
                }
                func point(_ t: CGFloat, lane: CGFloat) -> CGPoint {
                    let spread = sin(.pi * t) * (0.6 + 0.4 * cos(2 * .pi * t))
                    let wave = sin(2 * .pi * t) * 0.16
                    return CGPoint(x: inset + span * t, y: mid + size.height * (wave + lane * spread))
                }
                var lit = context
                lit.clip(to: Path(CGRect(x: 0, y: 0, width: inset + span * progress, height: size.height)))
                for index in -3...3 {
                    let lane = CGFloat(index) * 0.17
                    var path = Path()
                    path.move(to: point(0, lane: lane))
                    for step in 1...64 {
                        path.addLine(to: point(CGFloat(step) / 64, lane: lane))
                    }
                    context.stroke(path, with: .color(.white.opacity(0.23)), lineWidth: 0.9)
                    lit.stroke(path, with: .color(Color.peerMint.opacity(index == 0 ? 1 : 0.76)),
                               lineWidth: index == 0 ? 1.8 : 1.0)
                    if animate && index.isMultiple(of: 2) {
                        let cycle = timeline.date.timeIntervalSinceReferenceDate / 1.8 + Double(index + 3) * 0.21
                        let head = CGFloat(cycle.truncatingRemainder(dividingBy: 1))
                        let p = point(head, lane: lane)
                        lit.fill(Path(ellipseIn: CGRect(x: p.x - 2.2, y: p.y - 1.6, width: 4.4, height: 3.2)),
                                 with: .color(.white))
                    }
                }
                for t: CGFloat in [0, 1] {
                    let p = point(t, lane: 0)
                    context.fill(Path(ellipseIn: CGRect(x: p.x - 3, y: mid - 3, width: 6, height: 6)),
                                 with: .color(t == 0 || progress >= 1 ? Color.peerMint : .white.opacity(0.65)))
                }
                if progress > 0 && progress < 1 {
                    let head = point(progress, lane: 0)
                    let dot = CGRect(x: head.x - 3.5, y: head.y - 3.5, width: 7, height: 7)
                    context.fill(Path(ellipseIn: dot.insetBy(dx: -3, dy: -3)), with: .color(.white.opacity(0.13)))
                    context.fill(Path(ellipseIn: dot), with: .color(.white))
                }
            }
        }
    }
}

private struct SpeedGraph: View {
    let speeds: TransferSpeeds
    let title: LocalizedStringKey
    let rate: Double?
    let isLive: Bool
    var viewportHeight: CGFloat? = nil
    @Environment(\.horizontalSizeClass) private var horizontalSizeClass
    @Environment(\.verticalSizeClass) private var verticalSizeClass
    @Environment(\.dynamicTypeSize) private var typeSize

    private var chartHeight: CGFloat {
        if verticalSizeClass == .compact { return 94 }
        if typeSize.isAccessibilitySize { return 140 }
        if !isLive { return horizontalSizeClass == .regular ? 146 : 108 }
        if horizontalSizeClass == .regular {
            return min(380, max(200, (viewportHeight ?? 760) * 0.37))
        }
        return min(255, max(148, (viewportHeight ?? 720) * 0.33))
    }

    private var peak: Double? { speeds.samples.map(\.bytesPerSecond).max() }
    private var end: Double { speeds.samples.last?.elapsed ?? 0 }
    private var start: Double { max(0, end - TransferSpeeds.window) }
    private var ceilingRate: Double {
        guard let peak, peak >= 1 else { return 1 }
        let power = pow(10, floor(log10(peak)))
        let leading = peak / power
        let step: Double = leading <= 1 ? 1 : leading <= 2 ? 2 : leading <= 5 ? 5 : 10
        return step * power
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            ViewThatFits(in: .horizontal) {
                HStack(alignment: .firstTextBaseline) {
                    speedMetric.fixedSize()
                    Spacer(minLength: 14)
                    peakMetric.fixedSize()
                }
                VStack(alignment: .leading, spacing: 8) { speedMetric; peakMetric }
            }

            Chart {
                ForEach([0.0, 0.5, 1.0], id: \.self) { level in
                    RuleMark(y: .value("Speed", ceilingRate * level))
                        .foregroundStyle(Color.secondary.opacity(0.18))
                        .lineStyle(StrokeStyle(lineWidth: 0.6, dash: [3, 4]))
                        .accessibilityHidden(true)
                }
                ForEach(speeds.samples) { sample in
                    AreaMark(x: .value("Elapsed time", sample.elapsed),
                             y: .value("Speed", sample.bytesPerSecond))
                        .interpolationMethod(.monotone)
                        .foregroundStyle(LinearGradient(colors: [.peerAccent.opacity(0.34), .peerAccent.opacity(0)],
                                                        startPoint: .top, endPoint: .bottom))
                        .accessibilityHidden(true)
                    LineMark(x: .value("Elapsed time", sample.elapsed),
                             y: .value("Speed", sample.bytesPerSecond))
                        .interpolationMethod(.monotone)
                        .foregroundStyle(Color.peerAccent)
                        .lineStyle(StrokeStyle(lineWidth: 2.5, lineCap: .round, lineJoin: .round))
                        .accessibilityLabel(time(sample.elapsed))
                        .accessibilityValue(speed(sample.bytesPerSecond))
                }
                if let last = speeds.samples.last {
                    PointMark(x: .value("Elapsed time", last.elapsed),
                              y: .value("Speed", last.bytesPerSecond))
                        .foregroundStyle(Color.peerAccent)
                        .symbolSize(48)
                        .accessibilityHidden(true)
                }
            }
            .chartXScale(domain: start...max(start + 2, end))
            .chartYScale(domain: 0...ceilingRate)
            .chartXAxis {
                if end > 0 {
                    AxisMarks(values: timeTicks) { value in
                        if let elapsed = value.as(Double.self) {
                            AxisValueLabel(anchor: elapsed == start ? .topLeading : elapsed == timeTicks.last ? .topTrailing : .top) {
                                Text(verbatim: time(elapsed)).font(.caption2.monospacedDigit())
                            }
                        }
                    }
                }
            }
            .chartYAxis {
                if !speeds.samples.isEmpty {
                    AxisMarks(position: .trailing, values: chartHeight >= 120 ? [0.0, ceilingRate / 2, ceilingRate] : [0.0, ceilingRate]) { value in
                        if let rate = value.as(Double.self) {
                            AxisValueLabel {
                                Text(verbatim: rate > 0 ? speed(rate) : 0.formatted()).font(.caption2.monospacedDigit())
                            }
                        }
                    }
                }
            }
            .frame(height: chartHeight)
            .accessibilityLabel("Speed history")
            .accessibilityIdentifier("transfer.speedChart")

        }
    }

    private var timeTicks: [Double] {
        let upper = max(start + 2, end)
        if upper - start >= 8 && !typeSize.isAccessibilitySize {
            return [start, (start + upper) / 2, upper]
        }
        return [start, upper]
    }

    private var speedMetric: some View {
        VStack(alignment: .leading, spacing: 3) {
            Text(title).font(.caption.weight(.semibold)).textCase(.uppercase).tracking(0.5).foregroundStyle(.secondary)
            Text(verbatim: rate.map(speed) ?? "—")
                .font(.system(.title2, design: .rounded, weight: .bold).monospacedDigit())
                .accessibilityIdentifier("transfer.speed")
        }
        .fixedSize(horizontal: false, vertical: true)
    }

    @ViewBuilder private var peakMetric: some View {
        if speeds.samples.count >= 2, let peak {
            VStack(alignment: .leading, spacing: 3) {
                Text("Recent peak").font(.caption.weight(.semibold)).textCase(.uppercase).tracking(0.5).foregroundStyle(.secondary)
                Text(verbatim: speed(peak)).font(.subheadline.weight(.semibold).monospacedDigit())
            }
            .accessibilityElement(children: .combine)
            .fixedSize(horizontal: false, vertical: true)
        }
    }

    private func speed(_ rate: Double) -> String {
        let bytes = Int64(min(rate, Double(Int64.max / 2))).formatted(.byteCount(style: .file, spellsOutZero: false))
        return String(localized: "\(bytes)/s")
    }

    private func time(_ elapsed: Double) -> String {
        Duration.seconds(elapsed).formatted(.time(pattern: .minuteSecond))
    }
}

/// A compact four-step track that shows how far setup has progressed.
private struct PhaseSteps: View {
    let phase: TransferPhase
    let role: Role

    private var step: Int {
        switch phase {
        case .opening, .preparing: 0
        case .discovering: 1
        case .connecting: role == .send ? 2 : 1
        case .authenticating: 3
        default: 3
        }
    }

    var body: some View {
        HStack(spacing: 4) {
            ForEach(0..<4) { index in
                Capsule()
                    .fill(index <= step ? Color.peerAccent : Color.primary.opacity(0.1))
                    .frame(width: index == step ? 22 : 12, height: 4)
            }
        }
        .animation(.snappy, value: step)
        .accessibilityHidden(true)
    }
}

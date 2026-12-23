import BackgroundTasks
import UIKit

/// A continued task belongs to an active transfer, never to an idle listener.
@MainActor
final class BackgroundTransfer {
    private let identifier: String
    private var task: BGTask?
    private var expire: (() -> Void)?
    private var registered = false
    private var fraction: Double = 0

    init(_ role: Role) {
        identifier = Bundle.main.bundleIdentifier! + ".transfer." + role.rawValue
        if #available(iOS 26, *) {
            registered = BGTaskScheduler.shared.register(forTaskWithIdentifier: identifier, using: .main) { [weak self] task in
                MainActor.assumeIsolated { self?.attach(task) }
            }
        }
    }

    var canContinue: Bool { task != nil }

    @available(iOS 26, *)
    private func attach(_ incoming: BGTask) {
        guard expire != nil, let work = incoming as? BGContinuedProcessingTask else {
            incoming.setTaskCompleted(success: false)
            return
        }
        task = work
        work.expirationHandler = { [weak self] in
            DispatchQueue.main.async {
                guard let self, self.task === incoming else { return }
                self.expire?()
                self.finish(false)
            }
        }
        progress(fraction)
    }

    func start(title: String, onExpiration: @escaping () -> Void) {
        guard #available(iOS 26, *), registered, expire == nil else { return }
        expire = onExpiration
        fraction = 0
        let request = BGContinuedProcessingTaskRequest(identifier: identifier, title: title, subtitle: "Peerline")
        request.strategy = .fail
        do { try BGTaskScheduler.shared.submit(request) }
        catch { expire = nil }
    }

    func progress(_ value: Double) {
        fraction = min(1, max(0, value))
        if #available(iOS 26, *), let work = task as? BGContinuedProcessingTask {
            work.progress.totalUnitCount = 1000
            work.progress.completedUnitCount = Int64(fraction * 1000)
        }
    }

    func finish(_ success: Bool) {
        if expire != nil && task == nil { BGTaskScheduler.shared.cancel(taskRequestWithIdentifier: identifier) }
        expire = nil
        if success { progress(1) }
        task?.setTaskCompleted(success: success)
        task = nil
    }
}

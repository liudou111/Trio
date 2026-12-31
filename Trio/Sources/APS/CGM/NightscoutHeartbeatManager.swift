import BackgroundTasks
import Foundation
import UIKit

/// Background wake source for cloud CGM sources such as a Nightscout relay.
///
/// Trio's built-in BLE heartbeat is only created by AppGroupSource (xDrip4iOS),
/// so a Nightscout-only setup has no wake source once the app is suspended.
/// This manager schedules a periodic BGProcessingTask and also accepts a silent
/// push from the Nightscout relay. Both paths call
/// `FetchGlucoseManager.triggerHeartbeat()`, which reuses the existing
/// fetch -> store -> pump heartbeat -> loop pipeline.
final class NightscoutHeartbeatManager {
    static let shared = NightscoutHeartbeatManager()

    /// Must match an entry in Info.plist BGTaskSchedulerPermittedIdentifiers.
    static let taskIdentifier = "\(Bundle.main.bundleIdentifier ?? "").heartbeat"

    /// Requested earliest begin date. iOS does not guarantee exact timing.
    private let requestedInterval: TimeInterval = 5 * 60

    /// Bounded window for the Combine fetch pipeline to finish inside a BGTask.
    private let completionTimeout: TimeInterval = 20

    private let stateLock = NSLock()
    private var enabled = false

    private init() {}

    func setEnabled(_ enabled: Bool) {
        stateLock.lock()
        let changed = self.enabled != enabled
        self.enabled = enabled
        stateLock.unlock()

        if !enabled {
            BGTaskScheduler.shared.cancel(taskRequestWithIdentifier: Self.taskIdentifier)
        } else if changed {
            scheduleNext()
        }
    }

    /// Schedules the next background heartbeat. Call on the main thread.
    func scheduleNext() {
        guard isEnabled else { return }
        let request = BGProcessingTaskRequest(identifier: Self.taskIdentifier)
        request.earliestBeginDate = Date().addingTimeInterval(requestedInterval)
        request.requiresNetworkConnectivity = true
        request.requiresExternalPower = false
        do {
            try BGTaskScheduler.shared.submit(request)
            debug(.cgm, "Nightscout heartbeat scheduled")
        } catch {
            warning(.cgm, "Nightscout heartbeat scheduling failed", error: error)
        }
    }

    /// Called by the BGTask registration in AppDelegate.
    func handle(task: BGTask) {
        let taskID = startBackgroundTask(withName: "Nightscout heartbeat")
        let state = CompletionState()

        let finish: (Bool) -> Void = { [weak self] success in
            state.finishOnce {
                UIApplication.shared.endBackgroundTask(taskID)
                task.setTaskCompleted(success: success)
                self?.scheduleNext()
            }
        }

        task.expirationHandler = {
            finish(false)
        }

        fireHeartbeat()

        DispatchQueue.main.asyncAfter(deadline: .now() + completionTimeout) {
            finish(true)
        }
    }

    /// Called by AppDelegate when the Nightscout relay sends a silent push.
    func handleRemoteHeartbeat() {
        guard isEnabled else { return }
        fireHeartbeat()
        scheduleNext()
    }

    private func fireHeartbeat() {
        TrioApp.resolver.resolve(FetchGlucoseManager.self)?.triggerHeartbeat()
    }

    private var isEnabled: Bool {
        stateLock.lock()
        defer { stateLock.unlock() }
        return enabled
    }

    private final class CompletionState {
        private let lock = NSLock()
        private var finished = false

        func finishOnce(_ body: () -> Void) {
            lock.lock()
            guard !finished else {
                lock.unlock()
                return
            }
            finished = true
            lock.unlock()
            body()
        }
    }
}

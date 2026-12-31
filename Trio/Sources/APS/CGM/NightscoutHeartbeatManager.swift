import BackgroundTasks
import Foundation
import UIKit

/// Background wake source for cloud CGM sources such as a Nightscout relay.
///
/// Trio's built-in BLE heartbeat used by AppGroupSource (xDrip4iOS) does not
/// exist for a Nightscout-only setup. Three wake sources are merged here:
///   1. Pump BLE heartbeat (primary, reliable, no server required)
///   2. Silent APNs push from the Nightscout relay
///   3. BGProcessingTask as a fallback
///
/// All of them call `FetchGlucoseManager.triggerHeartbeat()`, which reuses the
/// existing fetch -> store -> pump heartbeat -> loop pipeline.
final class NightscoutHeartbeatManager {
    static let shared = NightscoutHeartbeatManager()

    /// Must match an entry in Info.plist BGTaskSchedulerPermittedIdentifiers.
    static let taskIdentifier = "\(Bundle.main.bundleIdentifier ?? "").heartbeat"

    /// Requested earliest begin date. iOS does not guarantee exact timing.
    private let requestedInterval: TimeInterval = 5 * 60

    /// Bounded window for the Combine fetch pipeline to finish in background.
    private let completionTimeout: TimeInterval = 20

    /// Avoids duplicate fetches when pump BLE, silent push and BGTask coincide.
    private let minimumFireInterval: TimeInterval = 45

    private let stateLock = NSLock()
    private var enabled = false
    private var lastFireDate: Date?
    private var waitingForInitialization = false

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
        let state = CompletionState()

        let finish: (Bool) -> Void = { [weak self] success in
            state.finishOnce {
                task.setTaskCompleted(success: success)
                self?.scheduleNext()
            }
        }

        task.expirationHandler = {
            finish(false)
        }

        if fireHeartbeat() {
            DispatchQueue.main.asyncAfter(deadline: .now() + completionTimeout) {
                finish(true)
            }
        } else {
            finish(true)
        }
    }

    /// Called by AppDelegate when the Nightscout relay sends a silent push.
    func handleRemoteHeartbeat() {
        guard isEnabled else { return }
        if fireHeartbeat() {
            scheduleNext()
        }
    }

    /// Called by BaseDeviceDataManager.pumpManagerBLEHeartbeatDidFire.
    /// The pump's BLE heartbeat wakes iOS via the bluetooth-central background
    /// mode, so this is the primary wake source for a Nightscout-only loop.
    func handlePumpHeartbeat() {
        guard isEnabled else { return }
        _ = fireHeartbeat()
    }

    /// Manual heartbeat from the Nightscout CGM settings screen.
    /// Bypasses the automatic throttle so the user gets an immediate fetch.
    func handleManualHeartbeat() {
        if !isEnabled {
            setEnabled(true)
        }
        let now = Date()
        stateLock.lock()
        lastFireDate = now
        stateLock.unlock()

        let backgroundTaskID = startBackgroundTask(withName: "Nightscout manual heartbeat fetch")
        DispatchQueue.main.asyncAfter(deadline: .now() + completionTimeout) {
            UIApplication.shared.endBackgroundTask(backgroundTaskID)
        }
        triggerWhenReady()
        debug(.cgm, "Nightscout manual heartbeat triggered")
    }

    var lastHeartbeatDate: Date? {
        stateLock.lock()
        defer { stateLock.unlock() }
        return lastFireDate
    }

    var heartbeatEnabled: Bool {
        isEnabled
    }

    @discardableResult
    private func fireHeartbeat() -> Bool {
        let now = Date()
        stateLock.lock()
        if let last = lastFireDate, now.timeIntervalSince(last) < minimumFireInterval {
            stateLock.unlock()
            debug(.cgm, "Nightscout heartbeat throttled")
            return false
        }
        lastFireDate = now
        stateLock.unlock()

        // Keep the process alive while the async Combine fetch pipeline runs.
        let backgroundTaskID = startBackgroundTask(withName: "Nightscout heartbeat fetch")
        DispatchQueue.main.asyncAfter(deadline: .now() + completionTimeout) {
            UIApplication.shared.endBackgroundTask(backgroundTaskID)
        }

        triggerWhenReady()
        return true
    }

    private func triggerWhenReady() {
        if let manager = TrioApp.resolver.resolve(FetchGlucoseManager.self) {
            manager.triggerHeartbeat()
            return
        }

        // A silent push or BGTask can wake the app before loadServices() has
        // populated the resolver. Wait for initialization, then fire once.
        guard !waitingForInitialization else { return }
        waitingForInitialization = true
        Foundation.NotificationCenter.default.addObserver(
            forName: .initializationCompleted,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            guard let self = self else { return }
            self.waitingForInitialization = false
            Foundation.NotificationCenter.default.removeObserver(
                self,
                name: .initializationCompleted,
                object: nil
            )
            TrioApp.resolver.resolve(FetchGlucoseManager.self)?.triggerHeartbeat()
        }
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

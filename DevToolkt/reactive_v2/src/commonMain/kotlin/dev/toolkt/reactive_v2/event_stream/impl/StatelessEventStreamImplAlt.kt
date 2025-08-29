package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal abstract class StatelessEventStreamImplAlt<
        EventT,
        DependencyBundleT,
        >(
    initialDependencyBundle: DependencyBundleT,
) : EventStreamImpl<EventT>() {
    sealed interface Mode<DependencyBundleT>

    interface NotificationProcess<DependencyBundleT> {
        fun stopNotifying(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundleT
    }

    @JvmInline
    value class PausedMode<DependencyBundleT>(
        val dependencyBundle: DependencyBundleT,
    ) : Mode<DependencyBundleT>

    @JvmInline
    value class ResumedMode<DependencyBundleT>(
        val notificationProcess: NotificationProcess<DependencyBundleT>,
    ) : Mode<DependencyBundleT>

    private var currentMode: Mode<DependencyBundleT> = PausedMode(
        dependencyBundle = initialDependencyBundle,
    )

    final override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessEventStreamImplAlt.currentMode as? PausedMode<DependencyBundleT>
            ?: throw AssertionError("The stream is not paused")

        this.currentMode = ResumedMode(
            startNotificationProcess(
                rewiringContext = rewiringContext,
                dependencyBundle = currentMode.dependencyBundle,
            ),
        )
    }

    final override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessEventStreamImplAlt.currentMode as? ResumedMode<DependencyBundleT>
            ?: throw AssertionError("The stream is not resumed")

        this.currentMode = PausedMode(
            dependencyBundle = currentMode.notificationProcess.stopNotifying(
                rewiringContext = rewiringContext,
            ),
        )
    }

    abstract fun startNotificationProcess(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundleT,
    ): NotificationProcess<DependencyBundleT>
}

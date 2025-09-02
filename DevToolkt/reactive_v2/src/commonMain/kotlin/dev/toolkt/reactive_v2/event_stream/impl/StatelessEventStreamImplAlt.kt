package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.event_stream.impl.StatelessCellImplAlt.SwitchedMode
import kotlin.jvm.JvmInline

internal abstract class StatelessEventStreamImplAlt<
        EventT,
        DependencyBundleT,
        >(
    initialDependencyBundle: DependencyBundleT,
) : EventStreamImpl<EventT>() {
    sealed interface Mode<out DependencyBundleT, out EventT>

    interface NotificationProcess<DependencyBundleT> {
        fun stopNotifying(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundleT
    }

    @JvmInline
    value class PausedMode<DependencyBundleT, EventT>(
        val dependencyBundle: DependencyBundleT,
    ) : Mode<DependencyBundleT, EventT>

    @JvmInline
    value class ResumedMode<DependencyBundleT, EventT>(
        val notificationProcess: NotificationProcess<DependencyBundleT>,
    ) : Mode<DependencyBundleT, EventT>

    data object TerminatedMode : Mode<Nothing, Nothing>

    @JvmInline
    value class DivertedMode<DependencyBundleT, EventT>(
        val successorEventStream: EventStreamImpl<EventT>,
    ) : Mode<DependencyBundleT, EventT>

    private var currentMode: Mode<DependencyBundleT, EventT> = PausedMode(
        dependencyBundle = initialDependencyBundle,
    )

    // FIXME: This is incorrect. What if a stateless stream's (e.g. a mapped stream) source terminates
    //  when this stream is paused?
    final override fun resolve(): EventStreamImpl<EventT> = when (val currentMode = this.currentMode) {
        is DivertedMode -> currentMode.successorEventStream.resolve()

        else -> this
    }

    final override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessEventStreamImplAlt.currentMode as? PausedMode<DependencyBundleT, EventT>
            ?: throw AssertionError("The stream is not paused")

        this.currentMode = ResumedMode(
            startNotifying(
                rewiringContext = rewiringContext,
                dependencyBundle = currentMode.dependencyBundle,
            ),
        )
    }

    final override val isTerminated: Boolean
        get() = currentMode is TerminatedMode

    final override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessEventStreamImplAlt.currentMode as? ResumedMode<DependencyBundleT, EventT>
            ?: throw AssertionError("The stream is not resumed")

        this.currentMode = PausedMode(
            dependencyBundle = currentMode.notificationProcess.stopNotifying(
                rewiringContext = rewiringContext,
            ),
        )
    }

    protected fun divertTo(
        rewiringContext: Transaction.RewiringContext,
        successorEventStream: EventStreamImpl<EventT>,
    ) {
        TODO()

        currentMode = DivertedMode(
            successorEventStream = successorEventStream,
        )
    }


    protected fun terminate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        currentMode = TerminatedMode
    }

    abstract fun startNotifying(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundleT,
    ): NotificationProcess<DependencyBundleT>
}

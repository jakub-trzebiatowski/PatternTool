package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

// TODO: Nuke
internal abstract class StatelessEventStreamImpl<
        EventT,
        /**
         * The mode of the event stream is its internal state determining whether it
         * needs to subscribe to its dependencies or not.
         */
        ModeT,
        /**
         * The mode when the event stream doesn't need to subscribe to its
         * dependencies because it has no subscribers on its own.
         *
         * This mode doesn't imply that the event stream doesn't (semantically) have
         * event occurrences, it just means that this object doesn't need to
         * be actively aware of that.
         */
        IdleModeT : ModeT,
        /**
         * The mode when the event stream needs to subscribe to its dependencies
         * because it notifies its own subscribers about event occurrences.
         *
         * This mode doesn't imply that the event stream really has event occurrences,
         * it just means that this event stream is actively waiting for potential
         * events.
         */
        LiveModeT : ModeT,
        >(
    initialMode: IdleModeT,
) : EventStreamImpl<EventT>() {
    private var currentMode: ModeT = initialMode

    @Suppress("UNCHECKED_CAST")
    final override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMuteState =
            currentMode as? IdleModeT ?: throw AssertionError("Alternating stream is not in the idle state")

        val newActiveState = enterLiveMode(
            context = rewiringContext,
            previousState = currentMuteState as IdleModeT,
        )

        this.currentMode = newActiveState
    }

    @Suppress("UNCHECKED_CAST")
    final override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentLoudState =
            currentMode as? LiveModeT ?: throw AssertionError("Alternating stream is not in the active state")

        val newIdleState = enterIdleMode(
            context = rewiringContext,
            previousState = currentLoudState as LiveModeT,
        )

        this.currentMode = newIdleState
    }

    abstract fun asIdleMode(
        mode: ModeT,
    ): IdleModeT?

    abstract fun asLiveMode(
        mode: ModeT,
    ): LiveModeT?

    abstract fun enterIdleMode(
        context: Transaction.RewiringContext,
        previousState: LiveModeT,
    ): IdleModeT

    abstract fun enterLiveMode(
        context: Transaction.RewiringContext,
        previousState: IdleModeT,
    ): LiveModeT
}

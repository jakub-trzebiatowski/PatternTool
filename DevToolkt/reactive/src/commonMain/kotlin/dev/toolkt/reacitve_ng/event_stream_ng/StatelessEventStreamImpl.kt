package dev.toolkt.reacitve_ng.event_stream_ng

internal abstract class StatelessEventStreamImpl<
        EventT,
        IdleStateT : StatelessEventStreamImpl.IdleState,
        ActiveStateT : StatelessEventStreamImpl.ActiveState,
        >(
    initialState: IdleStateT,
) : EventStreamImpl<EventT>() {
    internal interface State

    internal interface ActiveState : State

    internal interface IdleState : State

    private var currentState: State = initialState

   final override fun subscribe(
        listener: LinkedListener<EventT>,
    ): SubscriptionLink<EventT> {
        TODO("Not yet implemented")
    }

    @Suppress("UNCHECKED_CAST")
    final override fun onResumed() {
        val currentIdleState =
            currentState as? IdleState ?: throw AssertionError("Alternating stream is not in the idle state")

        val newActiveState = enterActiveState(
            previousState = currentIdleState as IdleStateT,
        )

        this.currentState = newActiveState
    }

    @Suppress("UNCHECKED_CAST")
    final override fun onPaused() {
        val currentActiveState =
            currentState as? ActiveState ?: throw AssertionError("Alternating stream is not in the active state")

        val newIdleState = enterIdleState(
            previousState = currentActiveState as ActiveStateT,
        )

        this.currentState = newIdleState
    }

    abstract fun enterIdleState(
        previousState: ActiveStateT,
    ): IdleStateT

    abstract fun enterActiveState(
        previousState: IdleStateT,
    ): ActiveStateT
}

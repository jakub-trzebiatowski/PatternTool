package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.reactive.effect.MomentContext

internal class MapEventStreamImpl<
        EventT,
        TransformedEventT,
        >(
    sourceEventStream: EventStreamImpl<EventT>,
    private val transform: context(MomentContext) (EventT) -> TransformedEventT,
) : StatelessEventStreamImpl<
        /* EventT = */ TransformedEventT,
        /* ModeT = */ MapEventStreamImpl.Mode<EventT>,
        /* IdleModeT = */ MapEventStreamImpl.IdleMode<EventT>,
        /* LiveModeT = */ MapEventStreamImpl.LiveMode<EventT>,
        >(
    initialMode = IdleMode(
        sourceEventStream = sourceEventStream,
    ),
) {
    sealed interface Mode<EventT>

    data class IdleMode<EventT>(
        val sourceEventStream: EventStreamImpl<EventT>,
    ) : Mode<EventT>

    data class LiveMode<EventT>(
        val sourceEventStreamSubscription: SubscriptionNg<EventT>,
    ) : Mode<EventT>

    override fun asIdleMode(
        mode: Mode<EventT>,
    ): IdleMode<EventT>? = mode as? IdleMode<EventT>

    override fun asLiveMode(
        mode: Mode<EventT>,
    ): LiveMode<EventT>? = mode as? LiveMode<EventT>


    override fun enterIdleMode(
        previousState: LiveMode<EventT>,
    ): IdleMode<EventT> = IdleMode(
        sourceEventStream = previousState.sourceEventStreamSubscription.unsubscribe(),
    )

    override fun enterLiveMode(
        previousState: IdleMode<EventT>,
    ): LiveMode<EventT> = LiveMode(
        sourceEventStreamSubscription = previousState.sourceEventStream.subscribe(
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    event: EventT,
                ) {
                    notifySubscribers(
                        event = TODO(),
                    )
                }
            },
        ),
    )
}

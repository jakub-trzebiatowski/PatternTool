package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.reactive.effect.MomentContext

internal class MapEventStreamImpl<
        EventT,
        TransformedEventT,
        > private constructor(
    source: EventStreamImpl<EventT>,
    transform: context(MomentContext) (EventT) -> TransformedEventT,
) : StatelessEventStreamImpl<
        TransformedEventT,
        MapEventStreamImpl.MapIdleState<EventT>,
        MapEventStreamImpl.MapActiveState<EventT>,
        >(
    initialState = MapIdleState(
        source = source,
    ),
) {
    data class MapIdleState<EventT>(
        val source: EventStreamImpl<EventT>,
    ) : IdleState

    data class MapActiveState<EventT>(
        val sourceSubscription: SubscriptionLink<EventT>,
    ) : ActiveState

    override fun enterIdleState(
        previousState: MapActiveState<EventT>,
    ): MapIdleState<EventT> {
        val source = previousState.sourceSubscription.unsubscribe()

        return MapIdleState(
            source = source,
        )
    }

    override fun enterActiveState(
        previousState: MapIdleState<EventT>,
    ): MapActiveState<EventT> {
        val sourceSubscription = previousState.source.subscribe(
            listener = object : LinkedListener<EventT>() {
                override fun handle(event: EventT) {

                }
            },
        )

        return MapActiveState(
            sourceSubscription = sourceSubscription,
        )
    }


}

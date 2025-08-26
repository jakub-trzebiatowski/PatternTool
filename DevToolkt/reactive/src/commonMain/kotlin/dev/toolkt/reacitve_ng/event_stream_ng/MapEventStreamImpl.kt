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
        MapEventStreamImpl.MapIdleMode<EventT>,
        MapEventStreamImpl.MapLiveMode<EventT>,
        >(
    initialMode = MapIdleMode(
        source = source,
    ),
) {
    data class MapIdleMode<EventT>(
        val source: EventStreamImpl<EventT>,
    ) : IdleMode

    data class MapLiveMode<EventT>(
        val sourceSubscription: SubscriptionLink<EventT>,
    ) : LiveMode

    override fun enterIdleMode(
        previousState: MapLiveMode<EventT>,
    ): MapIdleMode<EventT> {
        val source = previousState.sourceSubscription.unsubscribe()

        return MapIdleMode(
            source = source,
        )
    }

    override fun enterLiveMode(
        previousState: MapIdleMode<EventT>,
    ): MapLiveMode<EventT> {
        val sourceSubscription = previousState.source.subscribe(
            listener = object : LinkedListener<EventT>() {
                override fun handle(event: EventT) {

                }
            },
        )

        return MapLiveMode(
            sourceSubscription = sourceSubscription,
        )
    }


}

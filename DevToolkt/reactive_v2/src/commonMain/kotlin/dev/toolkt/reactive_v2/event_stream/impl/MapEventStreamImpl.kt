package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal class MapEventStreamImpl<EventT, TransformedEventT>(
    sourceEventStream: EventStreamImpl<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : AltStatelessEventStreamImpl<
        /* EventT = */ TransformedEventT,
        /* ComboDependencyT = */ MapEventStreamImpl.MapDependency<EventT>,
        /* ComboSubscriptionT = */ MapEventStreamImpl.MapSubscription<EventT>,
        >(
    initialDependency = MapDependency(
        sourceEventStream = sourceEventStream,
    ),
) {
    @JvmInline
    value class MapDependency<EventT>(
        val sourceEventStream: EventStreamImpl<EventT>,
    )

    @JvmInline
    value class MapSubscription<EventT>(
        val sourceEventStreamSubscription: Subscription<EventT>,
    )

    override fun subscribeToDependency(
        rewiringContext: Transaction.RewiringContext,
        comboDependency: MapDependency<EventT>,
    ): MapSubscription<EventT> = MapSubscription(
        sourceEventStreamSubscription = comboDependency.sourceEventStream.subscribe(
            rewiringContext = rewiringContext,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    event: EventT,
                ) {
                    notifySubscribers(
                        propagationContext = propagationContext,
                        event = transform(event),
                    )
                }
            },
        )
    )

    override fun extractLinkedDependency(
        rewiringContext: Transaction.RewiringContext,
        comboSubscription: MapSubscription<EventT>,
    ): MapDependency<EventT> = MapDependency(
        sourceEventStream = comboSubscription.sourceEventStreamSubscription.linkedOrigin,
    )
}

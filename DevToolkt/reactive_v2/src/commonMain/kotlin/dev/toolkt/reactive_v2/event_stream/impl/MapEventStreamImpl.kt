package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal class MapEventStreamImpl<EventT, TransformedEventT>(
    sourceEventStream: EventStreamImpl<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : ManagedEventStreamImpl<TransformedEventT>() {
    private val sourceSubscription = sourceEventStream.bindSubscriber(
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

    override fun resume(
        context: Transaction.RewiringContext,
    ) {
        sourceSubscription.subscribe(
            context = context,
        )
    }

    override fun pause(
        context: Transaction.RewiringContext,
    ) {
        sourceSubscription.unsubscribe(
            context = context,
        )
    }
}

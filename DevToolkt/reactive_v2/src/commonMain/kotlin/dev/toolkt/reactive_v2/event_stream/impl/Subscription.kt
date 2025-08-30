package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl.ManagedSubscription

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

}

internal fun <EventT> ManagedSubscription<EventT>.subscribe(
    rewiringContext: Transaction.RewiringContext,
) {
    linkedOrigin.addSubscription(
        context = rewiringContext,
        subscription = this,
    )
}

internal fun <EventT> ManagedSubscription<EventT>.unsubscribe(
    rewiringContext: Transaction.RewiringContext,
): EventStreamImpl<EventT> {
    val finalOrigin = linkedOrigin

    finalOrigin.removeSubscription(
        context = rewiringContext,
        subscription = this,
    )

    return finalOrigin
}

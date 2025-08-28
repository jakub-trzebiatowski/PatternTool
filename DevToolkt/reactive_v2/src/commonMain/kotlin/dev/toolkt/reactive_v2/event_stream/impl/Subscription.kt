package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    fun subscribe(
        context: Transaction.RewiringContext,
    )

    fun unsubscribe(
        context: Transaction.RewiringContext,
    ): EventStreamImpl<EventT>
}

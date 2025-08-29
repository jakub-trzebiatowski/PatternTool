package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    fun subscribe(
        rewiringContext: Transaction.RewiringContext,
    )

    fun unsubscribe(
        rewiringContext: Transaction.RewiringContext,
    ): EventStreamImpl<EventT>
}

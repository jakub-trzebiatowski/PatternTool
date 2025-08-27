package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.RewiringOperation
import dev.toolkt.reactive_v2.Transaction

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    @RewiringOperation
    fun unsubscribe(
        context: Transaction.RewiringContext,
    ): EventStreamImpl<EventT>
}

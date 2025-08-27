package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.RewiringOperation

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    @RewiringOperation
    fun unsubscribe(): EventStreamImpl<EventT>
}

package dev.toolkt.reactive_v2.event_stream

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    fun unsubscribe(): EventStreamImpl<EventT>
}

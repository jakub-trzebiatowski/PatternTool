package dev.toolkt.reactive.event_stream

internal interface Subscription<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    fun unsubscribe(): EventStreamImpl<EventT>
}

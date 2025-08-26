package dev.toolkt.reactive.event_stream

interface EventStream<EventT> {
    val impl: EventStreamImpl<EventT>
}

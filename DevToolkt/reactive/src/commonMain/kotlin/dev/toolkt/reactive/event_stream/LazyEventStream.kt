package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.event_stream.vertex.EventStreamVertex

class LazyEventStream<EventT>(
    private val eventStreamLazy: Lazy<EventStream<EventT>>,
) : VertexEventStream<EventT>() {
    override val vertex: EventStreamVertex<EventT> by lazy {
        val eventStream = eventStreamLazy.value

        eventStream as VertexEventStream<EventT> // FIXME: Remove this cast

        eventStream.vertex
    }
}

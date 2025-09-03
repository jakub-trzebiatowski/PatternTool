package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex

internal class OperatedEventStream<EventT>(
    initialVertex: EventStreamVertex<EventT>,
) : LiveEventStream<EventT> {
    override val vertex: EventStreamVertex<EventT>
        get() = TODO("Not yet implemented")
}

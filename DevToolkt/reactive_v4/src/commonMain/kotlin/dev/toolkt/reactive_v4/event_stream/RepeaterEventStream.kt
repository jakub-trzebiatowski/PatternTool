package dev.toolkt.reactive_v4.event_stream

import dev.toolkt.reactive_v4.event_stream.vertices.EventStreamVertex

class RepeaterEventStream<out EventT> : EventStream<EventT> {
    override val vertex: EventStreamVertex<EventT>
        get() = TODO("Not yet implemented")

}

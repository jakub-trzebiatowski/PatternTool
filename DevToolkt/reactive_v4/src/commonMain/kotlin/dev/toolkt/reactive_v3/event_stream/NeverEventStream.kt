package dev.toolkt.reactive_v4.event_stream

import dev.toolkt.reactive_v4.event_stream.vertices.EventStreamVertex
import dev.toolkt.reactive_v4.event_stream.vertices.SilentEventStreamVertex

data object NeverEventStream : EventStream<Nothing> {
    override val vertex: EventStreamVertex<Nothing> = SilentEventStreamVertex
}

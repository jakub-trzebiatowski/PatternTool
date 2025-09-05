package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertexBase
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex

internal class OperatedEventStream<EventT>(
    initialVertex: AudibleEventStreamVertexBase<EventT>,
) : LiveEventStream<EventT>() {
    private var currentVertex: EventStreamVertex<EventT> = initialVertex

    override val vertex: EventStreamVertex<EventT>
        get() {
            val freshVertex = currentVertex.ensureFresh()

            currentVertex = freshVertex

            return freshVertex
        }
}

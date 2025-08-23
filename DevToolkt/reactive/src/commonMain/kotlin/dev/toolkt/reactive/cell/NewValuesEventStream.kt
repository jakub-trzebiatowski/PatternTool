package dev.toolkt.reactive.cell

import dev.toolkt.reactive.event_stream.VertexEventStream
import dev.toolkt.reactive.event_stream.vertex.EventStreamVertex

class NewValuesEventStream<ValueT>(
    override val vertex: EventStreamVertex<ValueT>,
) : VertexEventStream<ValueT>()

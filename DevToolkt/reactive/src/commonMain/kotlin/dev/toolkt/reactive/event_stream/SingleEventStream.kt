package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.event_stream.vertex.SingleEventStreamVertex

internal class SingleEventStream<EventT> private constructor(
    override val vertex: SingleEventStreamVertex<EventT>,
) : VertexEventStream<EventT>() {
    companion object {
        context(momentContext: MomentContext) fun <EventT> construct(
            source: EventStream<EventT>,
        ): SingleEventStream<EventT> = SingleEventStream(
            vertex = SingleEventStreamVertex.construct(
                transaction = momentContext.transaction,
                source = source,
            ),
        )
    }
}

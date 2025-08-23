package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.event_stream.vertex.TakeEventStreamVertex

internal class TakeEventStream<EventT> private constructor(
    override val vertex: TakeEventStreamVertex<EventT>,
) : VertexEventStream<EventT>() {
    companion object {
        context(momentContext: MomentContext) fun <EventT> construct(
            source: EventStream<EventT>,
            count: Int,
        ): TakeEventStream<EventT> = TakeEventStream(
            vertex = TakeEventStreamVertex.construct(
                transaction = momentContext.transaction,
                source = source,
                count = count,
            ),
        )
    }
}

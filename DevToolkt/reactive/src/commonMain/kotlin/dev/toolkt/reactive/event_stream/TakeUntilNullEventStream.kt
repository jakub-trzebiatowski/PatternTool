package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.event_stream.vertex.TakeUntilNullEventStreamVertex

internal class TakeUntilNullEventStream<EventT : Any> private constructor(
    override val vertex: TakeUntilNullEventStreamVertex<EventT>,
) : VertexEventStream<EventT>() {
    companion object {
        context(momentContext: MomentContext) fun <EventT : Any> construct(
            source: EventStream<EventT?>,
        ): TakeUntilNullEventStream<EventT> = TakeUntilNullEventStream(
            vertex = TakeUntilNullEventStreamVertex.construct(
                transaction = momentContext.transaction,
                source = source,
            ),
        )
    }
}

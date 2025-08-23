package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.event_stream.vertex.PassiveExternalEventStreamVertex

internal class PassiveExternalEventStream<EventT>(
    observeExternally: (EventStream.Controller<EventT>) -> EventStream.ExternalObserver,
) : VertexEventStream<EventT>() {
    override val vertex = PassiveExternalEventStreamVertex(
        observeExternally = observeExternally,
    )
}

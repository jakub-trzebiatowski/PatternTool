package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl

sealed interface ProperEventStream<EventT> : EventStream<EventT> {}

internal val <EventT> ProperEventStream<EventT>.impl: EventStreamImpl<EventT>
    get() = when (this) {
        is IntermediateEventStream<EventT> -> impl
    }

package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl

sealed interface LiveEventStream<EventT> : EventStream<EventT>

internal val <EventT> LiveEventStream<EventT>.impl: EventStreamImpl<EventT>
    get() = when (this) {
        is IntermediateEventStream<EventT> -> impl
    }

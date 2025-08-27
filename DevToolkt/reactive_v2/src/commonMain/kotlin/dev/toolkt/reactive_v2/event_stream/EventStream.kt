package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.ExternalEventSink
import kotlin.jvm.JvmInline

@JvmInline
value class EventStream<EventT> internal constructor(
    internal val impl: EventStreamImpl<EventT>,
) {
    fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): EventStream<TransformedEventT> = TODO()

    fun pour(
        externalSink: ExternalEventSink<EventT>,
    ): ExternalEventSink.ExternalFlow {
        TODO()
    }
}

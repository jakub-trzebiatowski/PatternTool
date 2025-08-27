package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.ExternalEventSink
import dev.toolkt.reactive_v2.ExternalOperation
import dev.toolkt.reactive_v2.PureOperation
import kotlin.jvm.JvmInline

@JvmInline
value class EventStream<EventT> internal constructor(
    internal val impl: EventStreamImpl<EventT>,
) {
    @PureOperation
    fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): EventStream<TransformedEventT> = EventStream(
        impl = MapEventStreamImpl(
            sourceEventStream = impl,
            transform = transform,
        ),
    )

    @ExternalOperation
    fun pour(
        externalSink: ExternalEventSink<EventT>,
    ): ExternalEventSink.ExternalFlow {
        TODO()
    }
}

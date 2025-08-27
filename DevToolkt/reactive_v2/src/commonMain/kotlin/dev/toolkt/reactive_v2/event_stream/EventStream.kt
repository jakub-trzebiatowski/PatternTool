package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.ExternalEventSink
import dev.toolkt.reactive_v2.ExternalOperation
import dev.toolkt.reactive_v2.PureOperation
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.MapEventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.Subscriber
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
        val subscription = impl.subscribe(
            context = Transaction.RewiringContext.External,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(event: EventT) {
                    externalSink.consumeEvent(
                        event = event,
                    )
                }
            },
        )

        return object : ExternalEventSink.ExternalFlow {
            override fun stop() {
                subscription.unsubscribe(
                    context = Transaction.RewiringContext.External,
                )
            }
        }
    }
}

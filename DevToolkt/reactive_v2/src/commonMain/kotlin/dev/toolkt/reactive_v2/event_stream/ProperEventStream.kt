package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.ExternalEventSink
import dev.toolkt.reactive_v2.ExternalOperation
import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.PureOperation
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.ProperCell
import dev.toolkt.reactive_v2.cell.impl.StatefulCellImpl
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.MapEventStreamImplAlt
import dev.toolkt.reactive_v2.event_stream.impl.SingleEventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.Subscriber
import dev.toolkt.reactive_v2.event_stream.impl.TakeEventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.subscribe
import kotlin.jvm.JvmInline

@JvmInline
value class ProperEventStream<EventT> internal constructor(
    internal val impl: EventStreamImpl<EventT>,
): EventStream<EventT> {
    @PureOperation
    override fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): ProperEventStream<TransformedEventT> = ProperEventStream(
        impl = MapEventStreamImplAlt(
            sourceEventStream = impl,
            transform = transform,
        ),
    )

    context(momentContext: MomentContext) override fun hold(
        initialValue: EventT,
    ): ProperCell<EventT> = ProperCell(
        impl = StatefulCellImpl.construct(
            propagationContext = momentContext.propagationContext,
            initialValue = initialValue,
            takenValues = impl,
        ),
    )

    context(momentContext: MomentContext) override fun single(): ProperEventStream<EventT> = ProperEventStream(
        SingleEventStreamImpl.instantiate(
            propagationContext = momentContext.propagationContext,
            sourceEventStream = impl,
        ),
    )

    context(momentContext: MomentContext) override fun take(
        count: Int,
    ): ProperEventStream<EventT> = when {
        count < 0 -> {
            throw IllegalArgumentException("Count must be non-negative")
        }

        count == 0 -> {
            TODO("Never")
        }

        else -> ProperEventStream(
            TakeEventStreamImpl.instantiate(
                propagationContext = momentContext.propagationContext,
                sourceEventStream = impl,
                totalOccurrenceCount = count,
            ),
        )
    }

    @ExternalOperation
    fun pour(
        externalSink: ExternalEventSink<EventT>,
    ): ExternalEventSink.ExternalFlow {
        val subscription = impl.subscribe(
            rewiringContext = Transaction.RewiringContext.External,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    eventOccurrence: EventStreamImpl.EventOccurrence<EventT>?,
                    isTerminating: Boolean,
                ) {
                    eventOccurrence?.let {
                        externalSink.consumeEvent(
                            event = it.event,
                        )
                    }
                }
            },
        )

        return object : ExternalEventSink.ExternalFlow {
            override fun stop() {
                TODO()
            }
        }
    }
}

package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.ExternalEventSink
import dev.toolkt.reactive_v2.ExternalOperation
import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.PureOperation
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell
import dev.toolkt.reactive_v2.cell.ConstCell
import dev.toolkt.reactive_v2.cell.IntermediateCell
import dev.toolkt.reactive_v2.cell.ValueCell
import dev.toolkt.reactive_v2.cell.impl.StatefulCellImpl
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.MapEventStreamImplAlt
import dev.toolkt.reactive_v2.event_stream.impl.SingleEventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.Subscriber
import dev.toolkt.reactive_v2.event_stream.impl.TakeEventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.subscribe

sealed interface EventStream<out EventT>

@PureOperation
fun <EventT, TransformedEventT> EventStream<EventT>.map(
    transform: (EventT) -> TransformedEventT,
): EventStream<TransformedEventT> = when (this) {
    NeverEventStream -> NeverEventStream

    is ProperEventStream<EventT> -> IntermediateEventStream(
        impl = MapEventStreamImplAlt(
            sourceEventStream = impl,
            transform = transform,
        ),
    )
}

context(momentContext: MomentContext) fun <EventT> EventStream<EventT>.single(): EventStream<EventT> = when (this) {
    NeverEventStream -> NeverEventStream

    is ProperEventStream<EventT> -> IntermediateEventStream(
        impl = SingleEventStreamImpl.instantiate(
            propagationContext = momentContext.propagationContext,
            sourceEventStream = impl,
        ),
    )
}

context(momentContext: MomentContext) fun <EventT> EventStream<EventT>.take(
    count: Int,
): EventStream<EventT> = when {
    count < 0 -> throw IllegalArgumentException("Count must be non-negative")

    count == 0 -> NeverEventStream

    else -> when (this) {
        NeverEventStream -> NeverEventStream

        is ProperEventStream<EventT> -> IntermediateEventStream(
            TakeEventStreamImpl.instantiate(
                propagationContext = momentContext.propagationContext,
                sourceEventStream = impl,
                totalOccurrenceCount = count,
            ),
        )
    }
}

context(momentContext: MomentContext) fun <ValueT> EventStream<ValueT>.hold(
    initialValue: ValueT,
): Cell<ValueT> = when (this) {
    NeverEventStream -> ValueCell(
        constValue = initialValue,
    )

    is ProperEventStream<ValueT> -> IntermediateCell(
        impl = StatefulCellImpl.construct(
            propagationContext = momentContext.propagationContext,
            initialValue = initialValue,
            takenValues = impl,
        ),
    )
}

@ExternalOperation
fun <EventT> EventStream<EventT>.pour(
    externalSink: ExternalEventSink<@UnsafeVariance EventT>,
): ExternalEventSink.ExternalFlow = when (this) {
    NeverEventStream -> ExternalEventSink.ExternalFlow.Noop

    is ProperEventStream<EventT> -> {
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

        object : ExternalEventSink.ExternalFlow {
            override fun stop() {
                TODO()
            }
        }
    }
}

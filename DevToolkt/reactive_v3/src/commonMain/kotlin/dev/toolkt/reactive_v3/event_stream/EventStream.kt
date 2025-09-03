package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.reactive_v3.ExternalEventSink
import dev.toolkt.reactive_v3.ExternalOperation
import dev.toolkt.reactive_v3.MomentContext
import dev.toolkt.reactive_v3.PureOperation
import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.OperatedCell
import dev.toolkt.reactive_v3.cell.ConstCell
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.hold

sealed interface EventStream<out EventT> {
    companion object {
        fun <EventT1, EventT2, ResultT> merge2(
            eventStream1: EventStream<EventT1>,
            eventStream2: EventStream<EventT2>,
        ): EventStream<ResultT> = TODO()

        fun <EventT1, EventT2, EventT3, ResultT> merge3(
            eventStream1: EventStream<EventT1>,
            eventStream2: EventStream<EventT2>,
            eventStream3: EventStream<EventT3>,
        ): EventStream<ResultT> = TODO()

        fun <EventT1, EventT2, EventT3, EventT4, ResultT> merge4(
            eventStream1: EventStream<EventT1>,
            eventStream2: EventStream<EventT2>,
            eventStream3: EventStream<EventT3>,
            eventStream4: EventStream<EventT4>,
        ): EventStream<ResultT> = TODO()
    }

    val vertex: EventStreamVertex<EventT>
}

@PureOperation
fun <EventT, TransformedEventT> EventStream<EventT>.map(
    transform: (EventT) -> TransformedEventT,
): EventStream<TransformedEventT> = vertex.map(
    transform = transform,
).wrap()

context(momentContext: MomentContext) fun <EventT> EventStream<EventT>.single(): EventStream<EventT> = vertex.single(
    propagationContext = momentContext.propagationContext
).wrap()

context(momentContext: MomentContext) fun <EventT> EventStream<EventT>.take(
    count: Int,
): EventStream<EventT> = when {
    count < 0 -> throw IllegalArgumentException("Count must be non-negative")

    count == 0 -> NeverEventStream

    else -> vertex.take(
        propagationContext = momentContext.propagationContext,
        totalCount = count,
    ).wrap()
}

context(momentContext: MomentContext) fun <ValueT> EventStream<ValueT>.hold(
    initialValue: ValueT,
): Cell<ValueT> = vertex.hold(
    propagationContext = momentContext.propagationContext,
    initialValue = initialValue,
).wrap()

@ExternalOperation
fun <EventT> EventStream<EventT>.pour(
    externalSink: ExternalEventSink<@UnsafeVariance EventT>,
): ExternalEventSink.ExternalFlow = TODO()

package dev.toolkt.reactive_v4.event_stream

import dev.toolkt.reactive_v4.MomentContext
import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.PureOperation
import dev.toolkt.reactive_v4.cell.Cell
import dev.toolkt.reactive_v4.event_stream.vertices.EventStreamVertex
import dev.toolkt.reactive_v4.event_stream.vertices.hold

sealed interface EventStream<out EventT> {
    companion object {
        context(pureContext: PureContext) fun <EventT1, EventT2, ResultT> merge2(
            eventStream1: EventStream<EventT1>,
            eventStream2: EventStream<EventT2>,
        ): EventStream<ResultT> = TODO()

        context(pureContext: PureContext) fun <EventT1, EventT2, EventT3, ResultT> merge3(
            eventStream1: EventStream<EventT1>,
            eventStream2: EventStream<EventT2>,
            eventStream3: EventStream<EventT3>,
        ): EventStream<ResultT> = TODO()

        context(pureContext: PureContext) fun <EventT1, EventT2, EventT3, EventT4, ResultT> merge4(
            eventStream1: EventStream<EventT1>,
            eventStream2: EventStream<EventT2>,
            eventStream3: EventStream<EventT3>,
            eventStream4: EventStream<EventT4>,
        ): EventStream<ResultT> = TODO()

        context(pureContext: PureContext) fun <EventT1> divert(
            outerCell: Cell<EventStream<EventT1>>,
        ): EventStream<EventT1> = TODO()
    }

    val vertex: EventStreamVertex<EventT>
}

context(pureContext: PureContext) fun <EventT, TransformedEventT> EventStream<EventT>.map(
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

    count == 1 -> single()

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

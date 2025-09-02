package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.PureOperation
import dev.toolkt.reactive_v2.cell.Cell

interface EventStream<out EventT> {
    @PureOperation
    fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): ProperEventStream<TransformedEventT>

    context(momentContext: MomentContext) fun hold(
        initialValue: @UnsafeVariance EventT,
    ): Cell<EventT>

    context(momentContext: MomentContext) fun single(): EventStream<EventT>

    context(momentContext: MomentContext) fun take(
        count: Int,
    ): EventStream<EventT>
}

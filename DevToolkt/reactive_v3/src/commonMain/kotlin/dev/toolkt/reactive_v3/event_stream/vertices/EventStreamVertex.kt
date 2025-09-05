package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Entity
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.ConstCellVertex
import dev.toolkt.reactive_v3.event_stream.EventStream

sealed class EventStreamVertex<out EventT> : Entity() {
    internal abstract fun ensureFresh(): EventStreamVertex<EventT>

    internal abstract fun wrap(): EventStream<EventT>

    internal abstract fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): EventStreamVertex<TransformedEventT>

    internal abstract fun single(
        propagationContext: Transaction.PropagationContext,
    ): EventStreamVertex<EventT>

    internal abstract fun take(
        propagationContext: Transaction.PropagationContext,
        totalCount: Int,
    ): EventStreamVertex<EventT>

}

internal fun <EventT, SubEventT : EventT> EventStreamVertex<EventT>.hold(
    propagationContext: Transaction.PropagationContext,
    initialValue: SubEventT,
): CellVertex<EventT> = when (this) {
    is AudibleEventStreamVertex<EventT> -> this.holdEffectively(
        propagationContext = propagationContext,
        initialValue = initialValue,
    )

    SilentEventStreamVertex -> ConstCellVertex(
        constValue = initialValue,
    )
}

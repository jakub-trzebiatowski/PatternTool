package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.OperatedEventStream

internal abstract class AudibleEventStreamVertex<ValueT> : EventStreamVertex<ValueT>() {
    final override fun ensureFresh(): EventStreamVertex<ValueT> {
        TODO("Not yet implemented")
    }

    override fun <TransformedEventT> map(
        transform: (ValueT) -> TransformedEventT,
    ): EventStreamVertex<TransformedEventT> = MapEventStreamVertex.fresh(
        freshSourceEventStream = this,
        transform = transform,
    )

    override fun single(
        propagationContext: Transaction.PropagationContext,
    ): EventStreamVertex<ValueT> {
        TODO("Not yet implemented")
    }

    override fun take(
        propagationContext: Transaction.PropagationContext,
        totalCount: Int,
    ): EventStreamVertex<ValueT> {
        TODO("Not yet implemented")
    }

    fun holdAudibly(
        propagationContext: Transaction.PropagationContext,
        initialValue: ValueT,
    ): CellVertex<ValueT> {
        TODO("Not yet implemented")
    }

    final override fun wrap(): EventStream<ValueT> = OperatedEventStream(
        initialVertex = this,
    )

    protected abstract fun refresh(): EventStreamVertex<ValueT>

    protected fun dispose() {
        TODO()
    }
}

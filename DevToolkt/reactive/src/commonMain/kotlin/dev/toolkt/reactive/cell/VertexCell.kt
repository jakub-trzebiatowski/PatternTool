package dev.toolkt.reactive.cell

import dev.toolkt.reactive.cell.vertex.CellVertex
import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.event_stream.EventStream

abstract class VertexCell<ValueT> : ProperCell<ValueT>() {
    final override val newValues: EventStream<ValueT>
        get() = NewValuesEventStream(
            vertex = vertex.newValuesVertex,
        )

    context(momentContext: MomentContext) final override fun sample(): ValueT = vertex.stateVertex.getCurrentValue()

    final override val currentValueUnmanaged: ValueT
        get() = vertex.stateVertex.getCurrentValue()

    abstract val vertex: CellVertex<ValueT>
}

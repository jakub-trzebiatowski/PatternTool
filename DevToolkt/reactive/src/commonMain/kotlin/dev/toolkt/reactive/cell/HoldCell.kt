package dev.toolkt.reactive.cell

import dev.toolkt.reactive.cell.vertex.CellVertex
import dev.toolkt.reactive.cell.vertex.HoldCellVertex
import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.event_stream.EventStream

class HoldCell<ValueT> private constructor(
    override val vertex: CellVertex<ValueT>,
) : VertexCell<ValueT>() {
    companion object {
        context(momentContext: MomentContext) fun <ValueT> create(
            initialValue: ValueT,
            newValues: EventStream<ValueT>,
        ): HoldCell<ValueT> = HoldCell(
            vertex = HoldCellVertex.create(
                transaction = momentContext.transaction,
                initialValue = initialValue,
                newValues = newValues,
            ),
        )
    }
}

package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import dev.toolkt.reactive_v4.cell.ConstCell

abstract class InertCellVertex<ValueT> : CellVertex<ValueT>() {

    final override fun retrieveStableValue(probingContext: Transaction.ProbingContext): ValueT = resolveValue()

    final override fun ensureFresh(probingContext: Transaction.ProbingContext): CellVertex<ValueT> = this

    abstract fun resolveValue(): ValueT

    final override fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): InertCellVertex<TransformedValueT> = MapInertCellVertex(
        sourceCell = this,
        transform = transform,
    )

    final override fun wrap(): Cell<ValueT> = ConstCell(
        vertex = this,
    )
}

package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import dev.toolkt.reactive_v4.cell.ConstCell

internal abstract class InertCellVertex<out ValueT> : CellVertex<ValueT>() {
    final override fun retrieveStableValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT = retrieveInertValue()

    final override fun retrieveUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): Nothing? = null

    final override fun retrieveUpdate(
        propagationContext: Transaction.PropagationContext,
    ): NullUpdate = NullUpdate

    final override fun ensureFresh(probingContext: Transaction.ProbingContext): CellVertex<ValueT> = this

    abstract fun retrieveInertValue(): ValueT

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

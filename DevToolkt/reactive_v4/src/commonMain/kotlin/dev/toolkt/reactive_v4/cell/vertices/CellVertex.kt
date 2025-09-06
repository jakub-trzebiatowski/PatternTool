package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Entity
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell

sealed class CellVertex<out ValueT> : Entity() {
    internal abstract fun ensureFresh(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT>

    internal abstract fun retrieveStableValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT

    // if fresh??
    internal abstract fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): CellVertex<TransformedValueT>

    internal abstract fun wrap(): Cell<ValueT>
}

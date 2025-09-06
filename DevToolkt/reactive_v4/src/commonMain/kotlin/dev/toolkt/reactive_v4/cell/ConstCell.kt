package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.InertCellVertex

internal data class ConstCell<ValueT>(
    val vertex: InertCellVertex<ValueT>,
) : Cell<ValueT>() {
    override fun getPossiblyStaleVertex(): CellVertex<ValueT> = vertex

    override fun getFreshVertex(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT> = vertex
}

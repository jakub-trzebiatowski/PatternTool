package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.DynamicCellVertex

internal class OperatedCell<ValueT>(
    initialVertex: DynamicCellVertex<ValueT>,
) : LiveCell<ValueT>() {
    private var currentVertex: CellVertex<ValueT> = initialVertex

    override fun getPossiblyStaleVertex(): CellVertex<ValueT> = currentVertex

    override fun getFreshVertex(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT> {
        val freshVertex = currentVertex.ensureFresh(probingContext)

        currentVertex = freshVertex

        return freshVertex
    }
}

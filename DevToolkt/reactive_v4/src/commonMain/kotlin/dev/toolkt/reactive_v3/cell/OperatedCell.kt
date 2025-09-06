package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.DynamicCellVertex

internal class OperatedCell<ValueT>(
    initialVertex: DynamicCellVertex<ValueT>,
) : LiveCell<ValueT>() {
    private var currentVertex: CellVertex<ValueT> = initialVertex

    override val vertex: CellVertex<ValueT>
        get() {
            val freshVertex = currentVertex.ensureFresh()

            currentVertex = freshVertex

            return freshVertex
        }
}

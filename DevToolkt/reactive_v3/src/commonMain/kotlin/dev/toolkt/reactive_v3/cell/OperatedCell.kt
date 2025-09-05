package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.DynamicCellVertexBase

internal class OperatedCell<ValueT>(
    initialVertex: DynamicCellVertexBase<ValueT>,
) : LiveCell<ValueT>() {
    private var currentVertex: CellVertex<ValueT> = initialVertex

    override val vertex: CellVertex<ValueT>
        get() {
            val freshVertex = currentVertex.ensureFresh()

            currentVertex = freshVertex

            return freshVertex
        }
}

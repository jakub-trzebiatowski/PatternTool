package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.vertices.CellVertex

class OperatedCell<ValueT>(
    initialVertex: CellVertex<ValueT>,
) : Cell<ValueT> {
    override val vertex: CellVertex<ValueT>
        get() = TODO("Not yet implemented")
}

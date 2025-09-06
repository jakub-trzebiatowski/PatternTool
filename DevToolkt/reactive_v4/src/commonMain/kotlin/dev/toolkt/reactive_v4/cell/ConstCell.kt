package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.cell.vertices.InertCellVertex

internal data class ConstCell<ValueT>(
    override val vertex: InertCellVertex<ValueT>,
) : Cell<ValueT>

package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.cell.vertices.CellVertex

class StorageCell<ValueT> : Cell<ValueT> {
    fun store(value: ValueT) {

    }

    override val vertex: CellVertex<ValueT>
        get() = TODO("Not yet implemented")
}

package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.vertices.CellVertex

class StorageCell<ValueT> : Cell<ValueT> {
    fun store(value: ValueT) {

    }

    override val vertex: CellVertex<ValueT>
        get() = TODO("Not yet implemented")
}

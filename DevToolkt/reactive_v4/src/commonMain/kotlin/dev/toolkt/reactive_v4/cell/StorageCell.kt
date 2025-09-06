package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.vertices.CellVertex

class StorageCell<ValueT> : Cell<ValueT>() {
    fun store(value: ValueT) {

    }

    override fun getPossiblyStaleVertex(): CellVertex<ValueT> {
        TODO("Not yet implemented")
    }

    override fun getFreshVertex(probingContext: Transaction.ProbingContext): CellVertex<ValueT> = TODO("Not yet implemented")
}

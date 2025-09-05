package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.DynamicCellVertex
import dev.toolkt.reactive_v3.cell.vertices.DynamicCellVertexBase
import dev.toolkt.reactive_v3.cell.vertices.InertCellVertex

class CellVerifier<ValueT> internal constructor(
    initialSourceCell: DynamicCellVertexBase<ValueT>,
) {
    private var sourceCell: CellVertex<ValueT> = initialSourceCell

    private val receivedNewValues = mutableListOf<ValueT>()

    private val observer = object : DynamicCellVertex.Observer<ValueT> {
        override fun handleNewValue(
            newValue: ValueT,
        ) {
            receivedNewValues.add(newValue)
        }

        override fun handleSuccession(
            successorCell: CellVertex<ValueT>,
        ) {
            sourceCell = successorCell
        }
    }

    fun removeReceivedNewValues(): List<ValueT> {
        val receivedEvents = this.receivedNewValues.toList()

        this.receivedNewValues.clear()

        return receivedEvents
    }

    fun activate() {
        (sourceCell as? DynamicCellVertex<ValueT>)?.addObserver(
            observer = observer,
        )
    }

    fun deactivate() {
        (sourceCell as? DynamicCellVertex<ValueT>)?.removeObserver(
            observer = observer,
        )
    }
}

fun <EventT> Cell<EventT>.verify(): CellVerifier<EventT>? = when (val vertex = this.vertex) {
    is DynamicCellVertexBase<EventT> -> CellVerifier(
        initialSourceCell = vertex,
    )

    is InertCellVertex<EventT> -> null
}

fun <EventT> Cell<EventT>.verifyActivated(): CellVerifier<EventT>? = verify()?.apply {
    activate()
}

package dev.toolkt.reactive_v4.event_stream.test_utils

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.StatelessCellVertex
import dev.toolkt.reactive_v4.cell.vertices.DynamicCellVertex
import dev.toolkt.reactive_v4.cell.vertices.InertCellVertex

class CellVerifier<ValueT> internal constructor(
    initialSourceCell: DynamicCellVertex<ValueT>,
) {
    private var sourceCell: CellVertex<ValueT> = initialSourceCell

    private val receivedNewValues = mutableListOf<ValueT>()

    private val observer = object : StatelessCellVertex.Observer<ValueT>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        ) {
            receivedNewValues.add(newValue)
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCellVertex: CellVertex<ValueT>,
        ) {
            sourceCell = successorCellVertex
        }
    }

    fun removeReceivedNewValues(): List<ValueT> {
        val receivedEvents = this.receivedNewValues.toList()

        this.receivedNewValues.clear()

        return receivedEvents
    }

    fun activate() = Transaction.rewire { rewiringContext ->
        when (val sourceCell = this.sourceCell) {
            is DynamicCellVertex<ValueT> -> {
                sourceCell.addObserver(
                    rewiringContext = rewiringContext,
                    observer = observer,
                )
            }

            is InertCellVertex<ValueT> -> {
                // The cell is already frozen, activation does nothing
            }
        }
    }

    fun deactivate() = Transaction.rewire { rewiringContext ->
        when (val sourceCell = this.sourceCell) {
            is DynamicCellVertex<ValueT> -> {
                sourceCell.removeObserver(
                    rewiringContext = rewiringContext,
                    observer = observer,
                )
            }

            is InertCellVertex<ValueT> -> {
                // The cell is already frozen, deactivation does nothing
                // Possibly the cell was succeeded by an inert cell since
                // its effective activation
            }
        }
    }
}

fun <EventT> Cell<EventT>.verify(): CellVerifier<EventT>? = when (val vertex = this.getPossiblyStaleVertex()) {
    is DynamicCellVertex<EventT> -> CellVerifier(
        initialSourceCell = vertex,
    )

    is InertCellVertex<EventT> -> null
}

fun <EventT> Cell<EventT>.verifyActivated(): CellVerifier<EventT>? = verify()?.apply {
    activate()
}

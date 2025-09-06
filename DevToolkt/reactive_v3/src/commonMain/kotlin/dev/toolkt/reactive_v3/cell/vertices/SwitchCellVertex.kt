package dev.toolkt.reactive_v3.cell.vertices

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.Cell

internal class SwitchCellVertex<ValueT> private constructor(
    private var outerCell: CellVertex<Cell<ValueT>>,
    private var innerCell: CellVertex<ValueT>?,
) : StatelessCellVertex<ValueT>() {
    companion object {
        fun <ValueT> fresh(
            uncheckedOuterCell: CellVertex<Cell<ValueT>>,
        ): CellVertex<ValueT> = when (val freshOuterCell = uncheckedOuterCell.ensureFresh()) {
            is DynamicCellVertex<Cell<ValueT>> -> SwitchCellVertex(
                outerCell = freshOuterCell,
                innerCell = null,
            )

            is InertCellVertex<Cell<ValueT>> -> freshOuterCell.retrieveValue().vertex
        }
    }

    private val outerObserver = object : Observer<Cell<ValueT>>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: Cell<ValueT>,
        ) {
            val newInnerCell = newValue.vertex

            propagateNewValue(
                propagationContext = propagationContext,
                newValue = newInnerCell.retrieveValue(),
            )

            if (newInnerCell == innerCell) {
                return
            }

            propagationContext.enqueueRewiring {
                val oldInnerCell = innerCell
                    ?: throw IllegalStateException("Cannot switch inner cell without an existing observed inner cell")

                when (oldInnerCell) {
                    is DynamicCellVertex<ValueT> -> {
                        oldInnerCell.removeObserver(
                            observer = innerObserver,
                        )
                    }

                    is InertCellVertex<ValueT> -> {
                        // The old inner cell already froze
                    }
                }

                // What if the new cell succeeds at the moment when the outer cell updates to it?
                when (newInnerCell) {
                    is DynamicCellVertex<ValueT> -> {
                        newInnerCell.addObserver(
                            observer = innerObserver,
                        )
                    }

                    is InertCellVertex<ValueT> -> {
                        // The new inner cell is already inert. We don't need to observe it, but we also don't need to do
                        // anything special.
                    }
                }

                innerCell = newInnerCell
            }
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCell: CellVertex<Cell<ValueT>>,
        ) {
            val outerSuccessorCell = successorCell

            outerCell = outerSuccessorCell

            if (outerSuccessorCell is InertCellVertex<Cell<ValueT>>) {
                when (val innerSuccessorCell = outerSuccessorCell.retrieveValue().vertex) {
                    is DynamicCellVertex<ValueT> -> {
                        migrate(
                            rewiringContext = rewiringContext,
                            targetCell = innerSuccessorCell,
                        )
                    }

                    is InertCellVertex<ValueT> -> freeze(
                        rewiringContext = rewiringContext,
                        frozenCell = innerSuccessorCell,
                    )
                }
            }
        }
    }

    private val innerObserver = object : Observer<ValueT>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        ) {
            propagateNewValue(
                propagationContext = propagationContext,
                newValue = newValue,
            )
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCell: CellVertex<ValueT>,
        ) {
            innerCell = successorCell

            // Other than updating the reference, we don't handle the inner cell succession in any special way. We can't
            // migrate or freeze, as one of the next inner cells can be dynamic.
        }
    }

    override fun refresh(): CellVertex<ValueT> {
        val freshSourceCell = when (val freshSourceCell = outerCell.ensureFresh()) {
            is DynamicCellVertex<Cell<ValueT>> -> freshSourceCell

            is InertCellVertex<Cell<ValueT>> -> {
                return freshSourceCell.retrieveValue().vertex
            }
        }

        outerCell = freshSourceCell

        return this
    }

    override fun activate() {
        val dynamicOuterCell = when (val outerCell = this.outerCell) {
            is DynamicCellVertex -> outerCell

            is InertCellVertex -> {
                throw IllegalStateException("Cannot activate a switched cell with an inert outer cell")
            }
        }

        // If the outer cell is known to be inert, it should have been refreshed to the inner cell. It should never
        // be activated again.

        if (innerCell != null) {
            throw IllegalStateException("Cannot activate a switched cell with an existing observed inner cell")
        }

        val currentInnerCell = dynamicOuterCell.retrieveValue().vertex

        innerCell = currentInnerCell

        dynamicOuterCell.addObserver(
            observer = outerObserver,
        )

        when (currentInnerCell) {
            is DynamicCellVertex -> {
                currentInnerCell.addObserver(
                    observer = innerObserver,
                )
            }

            is InertCellVertex -> {
                // Even if the inner cell is inert, we activate normally, as one of the next inner cells can be dynamic.
            }
        }
    }

    override fun deactivate() {
        when (val outerCell = this.outerCell) {
            is DynamicCellVertex -> {
                outerCell.removeObserver(
                    observer = outerObserver,
                )
            }

            is InertCellVertex -> {
                throw IllegalStateException("Cannot deactivate a switched cell with an inert outer cell")
            }
        }

        val innerCell = this.innerCell
            ?: throw IllegalStateException("Cannot deactivate a switched cell without an observed inner cell")

        when (innerCell) {
            is DynamicCellVertex -> {
                innerCell.removeObserver(
                    observer = innerObserver,
                )
            }

            is InertCellVertex -> {
                // The inner cell might've become inert since this cell activated, or it might've always been inert
            }
        }

        this.innerCell = null
    }

    override fun probeValue(): ValueT = when (val currentInnerCell = this.innerCell) {
        // If the cell is inactive, we don't maintain a reference to the inner
        // cell. Let's compute the inner value on the fly.
        null -> outerCell.retrieveValue().vertex.retrieveValue()

        // If the cell is active, we can retrieve the inner value directly from
        // the inner cell
        else -> currentInnerCell.retrieveValue()
    }
}

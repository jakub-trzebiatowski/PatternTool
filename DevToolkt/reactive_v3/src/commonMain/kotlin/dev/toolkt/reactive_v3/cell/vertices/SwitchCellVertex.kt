package dev.toolkt.reactive_v3.cell.vertices

import dev.toolkt.reactive_v3.cell.Cell

class SwitchCellVertex<ValueT> private constructor(
    private var outerCell: CellVertex<Cell<ValueT>>,
    private var innerCell: CellVertex<ValueT>?,
) : StatelessCellVertex<ValueT>() {
    companion object {
        fun <ValueT> fresh(
            uncheckedOuterCell: CellVertex<Cell<ValueT>>,
        ): CellVertex<ValueT> = when (val freshOuterCell = uncheckedOuterCell.ensureFresh()) {
            is DynamicCellVertexBase<Cell<ValueT>> -> SwitchCellVertex(
                outerCell = freshOuterCell,
                innerCell = null,
            )

            is InertCellVertex<Cell<ValueT>> -> freshOuterCell.retrieveValue().vertex
        }
    }

    private val outerObserver = object : Observer<Cell<ValueT>> {
        override fun handleNewValue(
            newValue: Cell<ValueT>,
        ) {
            val oldInnerCell = innerCell
                ?: throw IllegalStateException("Cannot switch inner cell without an existing observed inner cell")

            val newInnerCell = newValue.vertex

            propagateNewValue(
                newValue = newInnerCell.retrieveValue(),
            )

            // TODO: Add/remove observers in the rewiring phase

            (oldInnerCell as? StatelessCellVertex<ValueT>)?.removeObserver(
                observer = innerObserver,
            )

            (newInnerCell as? StatelessCellVertex<ValueT>)?.addObserver(
                observer = innerObserver,
            )

            innerCell = newInnerCell
        }

        override fun handleSuccession(
            successorCell: CellVertex<Cell<ValueT>>,
        ) {
            val outerSuccessorCell = successorCell

            outerCell = outerSuccessorCell

            if (outerSuccessorCell is InertCellVertex<Cell<ValueT>>) {
                when (val innerSuccessorCell = outerSuccessorCell.retrieveValue().vertex) {
                    is DynamicCellVertexBase<ValueT> -> {
                        migrate(
                            targetCell = innerSuccessorCell,
                        )
                    }

                    is InertCellVertex<ValueT> -> freeze(
                        frozenCell = innerSuccessorCell
                    )
                }
            }
        }
    }

    private val innerObserver = object : Observer<ValueT> {
        override fun handleNewValue(
            newValue: ValueT,
        ) {
            propagateNewValue(
                newValue = newValue,
            )
        }

        override fun handleSuccession(
            successorCell: CellVertex<ValueT>,
        ) {
            innerCell = successorCell

            // Other than updating the reference, we don't handle the inner cell succession in any special way. We can't
            // migrate or freeze, as one of the next inner cells can be dynamic.
        }
    }

    override fun refresh(): CellVertex<ValueT> {
        val freshSourceCell = when (val freshSourceCell = outerCell.ensureFresh()) {
            is DynamicCellVertexBase<Cell<ValueT>> -> freshSourceCell

            is InertCellVertex<Cell<ValueT>> -> {
                return freshSourceCell.retrieveValue().vertex
            }
        }

        outerCell = freshSourceCell

        return this
    }

    override fun activate() {
        val dynamicOuterCell = outerCell as? StatelessCellVertex<Cell<ValueT>>
            ?: throw IllegalStateException("Cannot activate a switched cell with an inert outer cell")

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

        // The current inner cell can be either dynamic or inert. Even if it's inert, we activate normally, as one of
        // the next inner cells can be dynamic.
        (currentInnerCell as? StatelessCellVertex<ValueT>)?.addObserver(
            observer = innerObserver,
        )
    }

    override fun deactivate() {
        (outerCell as? StatelessCellVertex<Cell<ValueT>>)?.removeObserver(
            observer = outerObserver,
        )

        val innerCell = this.innerCell
            ?: throw IllegalStateException("Cannot deactivate a switched cell without an observed inner cell")

        (innerCell as? StatelessCellVertex<ValueT>)?.removeObserver(
            observer = innerObserver,
        )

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

package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell

internal class SwitchCellVertex<ValueT> private constructor(
    initialOuterCellVertex: DynamicCellVertex<Cell<ValueT>>,
) : StatelessCellVertex<ValueT>() {
    companion object {
        fun <ValueT> fresh(
            probingContext: Transaction.ProbingContext,
            freshOuterCellVertex: CellVertex<Cell<ValueT>>,
        ): CellVertex<ValueT> = when (freshOuterCellVertex) {
            is DynamicCellVertex -> SwitchCellVertex(
                initialOuterCellVertex = freshOuterCellVertex,
            )

            is InertCellVertex -> {
                val inertInnerCell = freshOuterCellVertex.resolveValue()

                inertInnerCell.getFreshVertex(
                    probingContext = probingContext,
                )
            }
        }
    }

    private var outerCell: CellVertex<Cell<ValueT>> = initialOuterCellVertex

    private var innerCell: CellVertex<ValueT>? = null

    private val outerObserver = object : Observer<Cell<ValueT>>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: Cell<ValueT>,
        ) {
            val newInnerCell = newValue.getFreshVertex(
                probingContext = propagationContext,
            )

            propagateNewValue(
                propagationContext = propagationContext,
                newValue = newInnerCell.retrieveStableValue(
                    probingContext = propagationContext,
                ),
            )

            if (newInnerCell == innerCell) {
                return
            }

            propagationContext.enqueueRewiring { rewiringContext ->
                val oldInnerCell = innerCell
                    ?: throw IllegalStateException("Cannot switch inner cell without an existing observed inner cell")

                when (oldInnerCell) {
                    is DynamicCellVertex<ValueT> -> {
                        oldInnerCell.removeObserver(
                            rewiringContext = rewiringContext,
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
                            rewiringContext = rewiringContext,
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
            successorCellVertex: CellVertex<Cell<ValueT>>,
        ) {
            val outerSuccessorCell = successorCellVertex

            outerCell = outerSuccessorCell

            if (outerSuccessorCell is InertCellVertex<Cell<ValueT>>) {
                val freshVertex = outerSuccessorCell.retrieveStableValue(
                    probingContext = TODO(),
                ).getFreshVertex(
                    probingContext = TODO(),
                )

                when (val innerSuccessorCell = freshVertex) {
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
            successorCellVertex: CellVertex<ValueT>,
        ) {
            innerCell = successorCellVertex

            // Other than updating the reference, we don't handle the inner cell succession in any special way. We can't
            // migrate or freeze, as one of the next inner cells can be dynamic.
        }
    }

    override fun refresh(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT> {
        val freshSourceCell = when (val freshSourceCell = outerCell.ensureFresh(probingContext)) {
            is DynamicCellVertex<Cell<ValueT>> -> freshSourceCell

            is InertCellVertex<Cell<ValueT>> -> {
                return freshSourceCell.retrieveStableValue(
                    probingContext = probingContext,
                ).getFreshVertex(probingContext)
            }
        }

        outerCell = freshSourceCell

        return this
    }

    override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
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

        val currentInnerCell = dynamicOuterCell.retrieveStableValue(
            probingContext = TODO(),
        ).getFreshVertex(
            probingContext = TODO(),
        )

        innerCell = currentInnerCell

        dynamicOuterCell.addObserver(
            rewiringContext = rewiringContext,
            observer = outerObserver,
        )

        when (currentInnerCell) {
            is DynamicCellVertex -> {
                currentInnerCell.addObserver(
                    rewiringContext = rewiringContext,
                    observer = innerObserver,
                )
            }

            is InertCellVertex -> {
                // Even if the inner cell is inert, we activate normally, as one of the next inner cells can be dynamic.
            }
        }
    }

    override fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        when (val outerCell = this.outerCell) {
            is DynamicCellVertex -> {
                outerCell.removeObserver(
                    rewiringContext = rewiringContext,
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
                    rewiringContext = rewiringContext,
                    observer = innerObserver,
                )
            }

            is InertCellVertex -> {
                // The inner cell might've become inert since this cell activated, or it might've always been inert
            }
        }

        this.innerCell = null
    }

    override fun probeValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT = when (val currentInnerCell = this.innerCell) {
        // If the cell is inactive, we don't maintain a reference to the inner
        // cell. Let's compute the inner value on the fly.
        null -> outerCell.retrieveStableValue(probingContext).getFreshVertex(probingContext)
            .retrieveStableValue(probingContext)

        // If the cell is active, we can retrieve the inner value directly from
        // the inner cell
        else -> currentInnerCell.retrieveStableValue(probingContext)
    }
}

package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction

internal class Map2DynamicCellVertex<ValueT1, ValueT2, TransformedValueT>(
    initialSourceCellVertex1: CellVertex<ValueT1>,
    initialSourceCellVertex2: CellVertex<ValueT2>,
    private val transform: (ValueT1, ValueT2) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        // FIXME: These vertices are already fresh?
        fun <ValueT1, ValueT2, TransformedValueT> fresh(
            probingContext: Transaction.ProbingContext,
            freshSourceCellVertex1: CellVertex<ValueT1>,
            freshSourceCellVertex2: CellVertex<ValueT2>,
            transform: (ValueT1, ValueT2) -> TransformedValueT,
        ): CellVertex<TransformedValueT> {
            val freshSourceCell1 = freshSourceCellVertex1.ensureFresh(
                probingContext = probingContext,
            )

            val freshSourceCell2 = freshSourceCellVertex2.ensureFresh(
                probingContext = probingContext,
            )

            if (freshSourceCell1 is InertCellVertex<ValueT1> && freshSourceCell2 is InertCellVertex<ValueT2>) {
                return Map2InertCellVertex(
                    sourceCell1 = freshSourceCell1,
                    sourceCell2 = freshSourceCell2,
                    transform = transform,
                )
            }

            return Map2DynamicCellVertex(
                initialSourceCellVertex1 = freshSourceCell1,
                initialSourceCellVertex2 = freshSourceCell2,
                transform = transform,
            )
        }
    }

    init {
        require(initialSourceCellVertex1 is DynamicCellVertex<ValueT1> || initialSourceCellVertex2 is DynamicCellVertex<ValueT2>) {
            "At least one of the initial source cells must be dynamic."
        }
    }

    private var sourceCellVertex1: CellVertex<ValueT1> = initialSourceCellVertex1

    private var sourceCellVertex2: CellVertex<ValueT2> = initialSourceCellVertex2

    private val observer1 = object : Observer<ValueT1>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT1,
        ) {
            propagateNewValue(
                propagationContext = propagationContext,
                newValue = transform(
                    newValue,
                    initialSourceCellVertex2.retrieveStableValue(
                        probingContext = propagationContext,
                    ),
                ),
            )
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCellVertex: CellVertex<ValueT1>,
        ) {
            sourceCellVertex1 = successorCellVertex

            freezeIfAppropriate(
                rewiringContext = rewiringContext,
            )
        }
    }

    private val observer2 = object : Observer<ValueT2>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT2,
        ) {
            propagateNewValue(
                propagationContext = propagationContext,
                newValue = transform(
                    initialSourceCellVertex1.retrieveStableValue(
                        probingContext = propagationContext,
                    ),
                    newValue,
                ),
            )
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCellVertex: CellVertex<ValueT2>,
        ) {
            sourceCellVertex2 = successorCellVertex

            freezeIfAppropriate(
                rewiringContext = rewiringContext,
            )
        }
    }

    private fun freezeIfAppropriate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val sourceCell1 = this.sourceCellVertex1
        val sourceCell2 = this.sourceCellVertex2

        if (sourceCell1 is InertCellVertex<ValueT1> && sourceCell2 is InertCellVertex<ValueT2>) {
            freeze(
                rewiringContext = rewiringContext,
                frozenCell = Map2InertCellVertex(
                    sourceCell1 = sourceCell1,
                    sourceCell2 = sourceCell2,
                    transform = transform,
                ),
            )
        }
    }

    override fun refresh(probingContext: Transaction.ProbingContext): CellVertex<TransformedValueT> {
        val freshSourceCell1 = sourceCellVertex1.ensureFresh(
            probingContext = probingContext,
        )

        val freshSourceCell2 = sourceCellVertex2.ensureFresh(
            probingContext = probingContext,
        )

        if (freshSourceCell1 is InertCellVertex<ValueT1> && freshSourceCell2 is InertCellVertex<ValueT2>) {
            dispose()

            return Map2InertCellVertex(
                sourceCell1 = freshSourceCell1,
                sourceCell2 = freshSourceCell2,
                transform = transform,
            )
        }

        sourceCellVertex1 = freshSourceCell1
        sourceCellVertex2 = freshSourceCell2

        return this
    }

    override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        if (sourceCellVertex1 is InertCellVertex<ValueT1> && sourceCellVertex2 is InertCellVertex<ValueT2>) {
            throw IllegalStateException("At least one of the source cells must be dynamic during activation.")
        }

        when (val sourceCell = sourceCellVertex1) {
            is DynamicCellVertex<ValueT1> -> {
                sourceCell.addObserver(
                    rewiringContext = rewiringContext,
                    observer = observer1,
                )
            }

            is InertCellVertex<ValueT1> -> {
                // The first source cell already froze
            }
        }

        when (val sourceCell = sourceCellVertex2) {
            is DynamicCellVertex<ValueT2> -> {
                sourceCell.addObserver(
                    rewiringContext = rewiringContext,
                    observer = observer2,
                )
            }

            is InertCellVertex<ValueT2> -> {
                // The second source cell already froze
            }
        }
    }

    override fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        if (sourceCellVertex1 is InertCellVertex<ValueT1> && sourceCellVertex2 is InertCellVertex<ValueT2>) {
            throw IllegalStateException("At least one of the source cells must be dynamic during deactivation.")
        }

        when (val sourceCell = sourceCellVertex1) {
            is DynamicCellVertex<ValueT1> -> {
                sourceCell.removeObserver(
                    rewiringContext = rewiringContext,
                    observer = observer1,
                )
            }

            is InertCellVertex<ValueT1> -> {
                // The first source cell already froze
            }
        }

        when (val sourceCell = sourceCellVertex2) {
            is DynamicCellVertex<ValueT2> -> {
                sourceCell.removeObserver(
                    rewiringContext = rewiringContext,
                    observer = observer2,
                )
            }

            is InertCellVertex<ValueT2> -> {
                // The second source cell already froze
            }
        }
    }

    override fun computeStableValue(
        probingContext: Transaction.ProbingContext,
    ): TransformedValueT = transform(
        sourceCellVertex1.retrieveStableValue(
            probingContext = probingContext,
        ),
        sourceCellVertex2.retrieveStableValue(
            probingContext = probingContext,
        ),
    )

    override fun computeUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<TransformedValueT>? {
        val sourceCell1NewValue = sourceCellVertex1.retrieveNewValue(
            propagationContext = propagationContext,
        )

        val sourceCell2NewValue = sourceCellVertex2.retrieveNewValue(
            propagationContext = propagationContext,
        )


        TODO()
//        return when {
//            sourceCell1NewValue.isUpdated || sourceCell2NewValue.isUpdated -> {
//                UpdatedValue(
//                    value = transform(
//                        sourceCell1NewValue.value,
//                        sourceCell2NewValue.value,
//                    ),
//                )
//            }
//
//            else -> null
//        }

    }

    override fun process(
        propagationContext: Transaction.PropagationContext,
    ) {
        TODO("Not yet implemented")
    }

    override fun computeUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<TransformedValueT> {
        TODO("Not yet implemented")
    }
}

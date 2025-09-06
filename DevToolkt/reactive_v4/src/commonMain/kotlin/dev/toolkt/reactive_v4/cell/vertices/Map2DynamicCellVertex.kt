package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction

internal class Map2DynamicCellVertex<ValueT1, ValueT2, TransformedValueT>(
    initialSourceCell1: CellVertex<ValueT1>,
    initialSourceCell2: CellVertex<ValueT2>,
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
                initialSourceCell1 = freshSourceCell1,
                initialSourceCell2 = freshSourceCell2,
                transform = transform,
            )
        }
    }

    init {
        require(initialSourceCell1 is DynamicCellVertex<ValueT1> || initialSourceCell2 is DynamicCellVertex<ValueT2>) {
            "At least one of the initial source cells must be dynamic."
        }
    }

    private var sourceCell1: CellVertex<ValueT1> = initialSourceCell1

    private var sourceCell2: CellVertex<ValueT2> = initialSourceCell2

    private val observer1 = object : Observer<ValueT1>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT1,
        ) {
            propagateNewValue(
                propagationContext = propagationContext,
                newValue = transform(
                    newValue,
                    initialSourceCell2.retrieveStableValue(
                        probingContext = propagationContext,
                    ),
                ),
            )
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCellVertex: CellVertex<ValueT1>,
        ) {
            sourceCell1 = successorCellVertex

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
                    initialSourceCell1.retrieveStableValue(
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
            sourceCell2 = successorCellVertex

            freezeIfAppropriate(
                rewiringContext = rewiringContext,
            )
        }
    }

    private fun freezeIfAppropriate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val sourceCell1 = this.sourceCell1
        val sourceCell2 = this.sourceCell2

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
        val freshSourceCell1 = sourceCell1.ensureFresh(probingContext)
        val freshSourceCell2 = sourceCell2.ensureFresh(probingContext)

        if (freshSourceCell1 is InertCellVertex<ValueT1> && freshSourceCell2 is InertCellVertex<ValueT2>) {
            dispose()

            return Map2InertCellVertex(
                sourceCell1 = freshSourceCell1,
                sourceCell2 = freshSourceCell2,
                transform = transform,
            )
        }

        sourceCell1 = freshSourceCell1
        sourceCell2 = freshSourceCell2

        return this
    }

    override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        if (sourceCell1 is InertCellVertex<ValueT1> && sourceCell2 is InertCellVertex<ValueT2>) {
            throw IllegalStateException("At least one of the source cells must be dynamic during activation.")
        }

        when (val sourceCell = sourceCell1) {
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

        when (val sourceCell = sourceCell2) {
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
        if (sourceCell1 is InertCellVertex<ValueT1> && sourceCell2 is InertCellVertex<ValueT2>) {
            throw IllegalStateException("At least one of the source cells must be dynamic during deactivation.")
        }

        when (val sourceCell = sourceCell1) {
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

        when (val sourceCell = sourceCell2) {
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
        sourceCell1.retrieveStableValue(
            probingContext = probingContext,
        ),
        sourceCell2.retrieveStableValue(
            probingContext = probingContext,
        ),
    )

    override fun computeNewValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<TransformedValueT>? {
        TODO("Not yet implemented")
    }

    override fun process(
        propagationContext: Transaction.PropagationContext,
    ) {
        TODO("Not yet implemented")
    }
}

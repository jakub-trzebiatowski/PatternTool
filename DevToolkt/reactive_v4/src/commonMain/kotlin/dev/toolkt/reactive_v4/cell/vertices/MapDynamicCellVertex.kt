package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction

internal class MapDynamicCellVertex<ValueT, TransformedValueT> private constructor(
    initialSourceCellVertex: DynamicCellVertex<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT, TransformedValueT> fresh(
            freshSourceCellVertex: CellVertex<ValueT>,
            transform: (ValueT) -> TransformedValueT,
        ): CellVertex<TransformedValueT> = when (freshSourceCellVertex) {
            is DynamicCellVertex<ValueT> -> MapDynamicCellVertex(
                initialSourceCellVertex = freshSourceCellVertex,
                transform = transform,
            )

            is InertCellVertex<ValueT> -> MapInertCellVertex(
                sourceCell = freshSourceCellVertex,
                transform = transform,
            )
        }
    }

    private var sourceCellVertex: CellVertex<ValueT> = initialSourceCellVertex

    private val observer = object : Observer<ValueT>() {
        override fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        ) {
            propagateNewValue(
                propagationContext = propagationContext,
                newValue = transform(newValue),
            )
        }

        override fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCellVertex: CellVertex<ValueT>,
        ) {
            sourceCellVertex = successorCellVertex

            if (successorCellVertex is InertCellVertex<ValueT>) {
                freeze(
                    rewiringContext = rewiringContext,
                    frozenCell = MapInertCellVertex(
                        sourceCell = successorCellVertex,
                        transform = transform,
                    ),
                )
            }
        }
    }

    override fun refresh(probingContext: Transaction.ProbingContext): CellVertex<TransformedValueT> {
        val freshSourceCell = when (val freshSourceCell = sourceCellVertex.ensureFresh(probingContext)) {
            is DynamicCellVertex<ValueT> -> freshSourceCell

            is InertCellVertex<ValueT> -> {
                return MapInertCellVertex(
                    sourceCell = freshSourceCell,
                    transform = transform,
                )
            }
        }

        sourceCellVertex = freshSourceCell

        return this
    }

    override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        when (val sourceCell = this.sourceCellVertex) {
            is DynamicCellVertex<ValueT> -> {
                sourceCell.addObserver(
                    rewiringContext = rewiringContext,
                    observer = observer,
                )
            }

            is InertCellVertex<ValueT> -> {
                throw IllegalStateException("Cannot activate a mapped cell with an inert source")
            }
        }
    }

    override fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        when (val sourceCell = this.sourceCellVertex) {
            is DynamicCellVertex<ValueT> -> {
                sourceCell.removeObserver(
                    rewiringContext = rewiringContext,
                    observer = observer,
                )
            }

            is InertCellVertex<ValueT> -> {
                throw IllegalStateException("Cannot deactivate a mapped cell with an inert source")
            }
        }
    }

    override fun computeStableValue(
        probingContext: Transaction.ProbingContext,
    ): TransformedValueT = transform(
        sourceCellVertex.retrieveStableValue(
            probingContext = probingContext,
        ),
    )

    override fun computeUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<TransformedValueT>? {
        val sourceUpdatedValue = sourceCellVertex.retrieveUpdatedValue(
            propagationContext = propagationContext,
        ) ?: return null

        return UpdatedValue(
            value = transform(sourceUpdatedValue.value),
        )
    }

    override fun computeUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<TransformedValueT> {
        TODO("Not yet implemented")
    }

    override fun process(
        propagationContext: Transaction.PropagationContext,
    ) {
        TODO("Not yet implemented")
    }
}

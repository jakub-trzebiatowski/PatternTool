package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction

internal class MapDynamicCellVertex<ValueT, TransformedValueT> private constructor(
    private var sourceCell: CellVertex<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT, TransformedValueT> fresh(
            uncheckedSourceCell: DynamicCellVertex<ValueT>,
            transform: (ValueT) -> TransformedValueT,
        ): CellVertex<TransformedValueT> = when (val freshSourceCell = uncheckedSourceCell.ensureFresh()) {
            is DynamicCellVertex<ValueT> -> MapDynamicCellVertex(
                sourceCell = freshSourceCell,
                transform = transform,
            )

            is InertCellVertex<ValueT> -> MapInertCellVertex(
                sourceCell = freshSourceCell,
                transform = transform,
            )
        }
    }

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
            successorCell: CellVertex<ValueT>,
        ) {
            sourceCell = successorCell

            if (successorCell is InertCellVertex<ValueT>) {
                freeze(
                    rewiringContext = rewiringContext,
                    frozenCell = MapInertCellVertex(
                        sourceCell = successorCell,
                        transform = transform,
                    ),
                )
            }
        }
    }

    override fun refresh(): CellVertex<TransformedValueT> {
        val freshSourceCell = when (val freshSourceCell = sourceCell.ensureFresh()) {
            is DynamicCellVertex<ValueT> -> freshSourceCell

            is InertCellVertex<ValueT> -> {
                return MapInertCellVertex(
                    sourceCell = freshSourceCell,
                    transform = transform,
                )
            }
        }

        sourceCell = freshSourceCell

        return this
    }

    override fun activate() {
        when (val sourceCell = this.sourceCell) {
            is DynamicCellVertex<ValueT> -> {
                sourceCell.addObserver(
                    observer = observer,
                )
            }

            is InertCellVertex<ValueT> -> {
                throw IllegalStateException("Cannot activate a mapped cell with an inert source")
            }
        }
    }

    override fun deactivate() {
        when (val sourceCell = this.sourceCell) {
            is DynamicCellVertex<ValueT> -> {
                sourceCell.removeObserver(
                    observer = observer,
                )
            }

            is InertCellVertex<ValueT> -> {
                throw IllegalStateException("Cannot deactivate a mapped cell with an inert source")
            }
        }
    }

    override fun probeValue(): TransformedValueT = transform(
        sourceCell.retrieveValue(),
    )
}

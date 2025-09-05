package dev.toolkt.reactive_v3.cell.vertices

class Map2DynamicCellVertex<ValueT1, ValueT2, TransformedValueT>(
    private var sourceCell1: CellVertex<ValueT1>,
    private var sourceCell2: CellVertex<ValueT2>,
    private val transform: (ValueT1, ValueT2) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT1, ValueT2, TransformedValueT> fresh(
            uncheckedSourceCell1: CellVertex<ValueT1>,
            uncheckedSourceCell2: CellVertex<ValueT2>,
            transform: (ValueT1, ValueT2) -> TransformedValueT,
        ): CellVertex<TransformedValueT> {
            val freshSourceCell1 = uncheckedSourceCell1.ensureFresh()

            val freshSourceCell2 = uncheckedSourceCell2.ensureFresh()

            if (freshSourceCell1 is InertCellVertex<ValueT1> && freshSourceCell2 is InertCellVertex<ValueT2>) {
                return Map2InertCellVertex(
                    sourceCell1 = freshSourceCell1,
                    sourceCell2 = freshSourceCell2,
                    transform = transform,
                )
            }

            return Map2DynamicCellVertex(
                sourceCell1 = freshSourceCell1,
                sourceCell2 = freshSourceCell2,
                transform = transform,
            )
        }
    }

    private val observer1 = object : Observer<ValueT1> {
        override fun handleNewValue(
            newValue: ValueT1,
        ) {
            propagateNewValue(
                newValue = transform(
                    newValue,
                    sourceCell2.retrieveValue(),
                ),
            )
        }

        override fun handleSuccession(
            successorCell: CellVertex<ValueT1>,
        ) {
            sourceCell1 = successorCell

            freezeIfAppropriate()
        }
    }

    private val observer2 = object : Observer<ValueT2> {
        override fun handleNewValue(
            newValue: ValueT2,
        ) {
            propagateNewValue(
                newValue = transform(
                    sourceCell1.retrieveValue(),
                    newValue,
                ),
            )
        }

        override fun handleSuccession(
            successorCell: CellVertex<ValueT2>,
        ) {
            sourceCell2 = successorCell

            freezeIfAppropriate()
        }
    }

    private fun freezeIfAppropriate() {
        val sourceCell1 = this.sourceCell1
        val sourceCell2 = this.sourceCell2

        if (
            sourceCell1 is InertCellVertex<ValueT1> &&
            sourceCell2 is InertCellVertex<ValueT2>
        ) {
            freeze(
                frozenCell = Map2InertCellVertex(
                    sourceCell1 = sourceCell1,
                    sourceCell2 = sourceCell2,
                    transform = transform,
                ),
            )
        }
    }

    override fun refresh(): CellVertex<TransformedValueT> {
        val freshSourceCell1 = sourceCell1.ensureFresh()
        val freshSourceCell2 = sourceCell2.ensureFresh()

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

    override fun activate() {
        (sourceCell1 as? StatelessCellVertex<ValueT1>)?.addObserver(
            observer = observer1,
        )

        (sourceCell2 as? StatelessCellVertex<ValueT2>)?.addObserver(
            observer = observer2,
        )
    }

    override fun deactivate() {
        (sourceCell1 as? StatelessCellVertex<ValueT1>)?.removeObserver(
            observer = observer1,
        )

        (sourceCell2 as? StatelessCellVertex<ValueT2>)?.removeObserver(
            observer = observer2,
        )
    }

    override fun probeValue(): TransformedValueT = transform(
        sourceCell1.retrieveValue(),
        sourceCell2.retrieveValue(),
    )
}

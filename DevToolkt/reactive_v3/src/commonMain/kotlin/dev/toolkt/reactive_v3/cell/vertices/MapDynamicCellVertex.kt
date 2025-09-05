package dev.toolkt.reactive_v3.cell.vertices

class MapDynamicCellVertex<ValueT, TransformedValueT> private constructor(
    private var sourceCell: CellVertex<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT, TransformedValueT> fresh(
            uncheckedSourceCell: DynamicCellVertexBase<ValueT>,
            transform: (ValueT) -> TransformedValueT,
        ): CellVertex<TransformedValueT> = when (val freshSourceCell = uncheckedSourceCell.ensureFresh()) {
            is DynamicCellVertexBase<ValueT> -> MapDynamicCellVertex(
                sourceCell = freshSourceCell,
                transform = transform,
            )

            is InertCellVertex<ValueT> -> MapInertCellVertex(
                sourceCell = freshSourceCell,
                transform = transform,
            )
        }
    }

    private val observer = object : Observer<ValueT> {
        override fun handleNewValue(
            newValue: ValueT,
        ) {
            propagateNewValue(
                newValue = transform(newValue),
            )
        }

        override fun handleSuccession(
            successorCell: CellVertex<ValueT>,
        ) {
            sourceCell = successorCell

            freezeIfAppropriate()
        }
    }

    private fun freezeIfAppropriate() {
        val sourceCell = this.sourceCell

        if (sourceCell is InertCellVertex<ValueT>) {
            freeze(
                frozenCell = MapInertCellVertex(
                    sourceCell = sourceCell,
                    transform = transform,
                ),
            )
        }
    }

    override fun refresh(): CellVertex<TransformedValueT> {
        val freshSourceCell = when (val freshSourceCell = sourceCell.ensureFresh()) {
            is DynamicCellVertexBase<ValueT> -> freshSourceCell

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
        val dynamicSourceCell = sourceCell as? StatelessCellVertex<ValueT>
            ?: throw IllegalStateException("Cannot activate a mapped cell with an inert source")

        dynamicSourceCell.addObserver(
            observer = observer,
        )
    }

    override fun deactivate() {
        val dynamicSourceCell = sourceCell as? StatelessCellVertex<ValueT>
            ?: throw IllegalStateException("Cannot deactivate a mapped cell with an inert source")

        dynamicSourceCell.removeObserver(
            observer = observer,
        )
    }

    override fun probeValue(): TransformedValueT = transform(
        sourceCell.retrieveValue(),
    )
}

package dev.toolkt.reactive_v3.cell.vertices

internal class Map3DynamicCellVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
    initialSourceCell1: CellVertex<ValueT1>,
    initialSourceCell2: CellVertex<ValueT2>,
    initialSourceCell3: CellVertex<ValueT3>,
    private val transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT1, ValueT2, ValueT3, TransformedValueT> fresh(
            uncheckedSourceCell1: CellVertex<ValueT1>,
            uncheckedSourceCell2: CellVertex<ValueT2>,
            uncheckedSourceCell3: CellVertex<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
        ): CellVertex<TransformedValueT> {
            val freshSourceCell1 = uncheckedSourceCell1.ensureFresh()
            val freshSourceCell2 = uncheckedSourceCell2.ensureFresh()
            val freshSourceCell3 = uncheckedSourceCell3.ensureFresh()

            if (
                freshSourceCell1 is InertCellVertex<ValueT1> &&
                freshSourceCell2 is InertCellVertex<ValueT2> &&
                freshSourceCell3 is InertCellVertex<ValueT3>
            ) {
                return Map3InertCellVertex(
                    sourceCell1 = freshSourceCell1,
                    sourceCell2 = freshSourceCell2,
                    sourceCell3 = freshSourceCell3,
                    transform = transform,
                )
            }

            return Map3DynamicCellVertex(
                initialSourceCell1 = freshSourceCell1,
                initialSourceCell2 = freshSourceCell2,
                initialSourceCell3 = freshSourceCell3,
                transform = transform,
            )
        }
    }

    init {
        require(
            initialSourceCell1 is DynamicCellVertex<ValueT1> ||
                    initialSourceCell2 is DynamicCellVertex<ValueT2> ||
                    initialSourceCell3 is DynamicCellVertex<ValueT3>
        ) {
            "At least one of the initial source cells must be dynamic."
        }
    }

    private var sourceCell1: CellVertex<ValueT1> = initialSourceCell1

    private var sourceCell2: CellVertex<ValueT2> = initialSourceCell2

    private var sourceCell3: CellVertex<ValueT3> = initialSourceCell3

    override fun refresh(): CellVertex<TransformedValueT> {
        val freshSourceCell1 = sourceCell1.ensureFresh()
        val freshSourceCell2 = sourceCell2.ensureFresh()
        val freshSourceCell3 = sourceCell3.ensureFresh()

        if (
            freshSourceCell1 is InertCellVertex<ValueT1> &&
            freshSourceCell2 is InertCellVertex<ValueT2> &&
            freshSourceCell3 is InertCellVertex<ValueT3>
        ) {
            dispose()

            return Map3InertCellVertex(
                sourceCell1 = freshSourceCell1,
                sourceCell2 = freshSourceCell2,
                sourceCell3 = freshSourceCell3,
                transform = transform,
            )
        }

        sourceCell1 = freshSourceCell1
        sourceCell2 = freshSourceCell2
        sourceCell3 = freshSourceCell3

        return this
    }

    override fun activate() {
        TODO("Not yet implemented")
    }

    override fun deactivate() {
        TODO("Not yet implemented")
    }

    override fun probeValue(): TransformedValueT = transform(
        sourceCell1.retrieveValue(),
        sourceCell2.retrieveValue(),
        sourceCell3.retrieveValue(),
    )
}

package dev.toolkt.reactive_v4.cell.vertices

internal class Map2InertCellVertex<ValueT1, ValueT2, TransformedValueT>(
    private val sourceCell1: InertCellVertex<ValueT1>,
    private val sourceCell2: InertCellVertex<ValueT2>,
    private val transform: (ValueT1, ValueT2) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun retrieveInertValue(): TransformedValueT = transform(
        sourceCell1.retrieveInertValue(),
        sourceCell2.retrieveInertValue(),
    )
}

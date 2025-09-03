package dev.toolkt.reactive_v3.cell.vertices

class Map2InertCellVertex<ValueT1, ValueT2, TransformedValueT>(
    private val sourceCell1: InertCellVertex<ValueT1>,
    private val sourceCell2: InertCellVertex<ValueT2>,
    private val transform: (ValueT1, ValueT2) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun resolveValue(): TransformedValueT = transform(
        sourceCell1.resolveValue(),
        sourceCell2.resolveValue(),
    )
}

package dev.toolkt.reactive_v4.cell.vertices

class Map3InertCellVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
    private val sourceCell1: InertCellVertex<ValueT1>,
    private val sourceCell2: InertCellVertex<ValueT2>,
    private val sourceCell3: InertCellVertex<ValueT3>,
    private val transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun resolveValue(): TransformedValueT = transform(
        sourceCell1.resolveValue(),
        sourceCell2.resolveValue(),
        sourceCell3.resolveValue(),
    )
}

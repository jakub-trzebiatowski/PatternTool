package dev.toolkt.reactive_v3.cell.vertices

class MapInertCellVertex<ValueT, TransformedValueT>(
    private val sourceCell: InertCellVertex<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun resolveValue(): TransformedValueT = transform(
        sourceCell.resolveValue(),
    )
}

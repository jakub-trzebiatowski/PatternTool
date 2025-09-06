package dev.toolkt.reactive_v4.cell.vertices

class MapInertCellVertex<ValueT, TransformedValueT>(
    private val sourceCell: InertCellVertex<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun retrieveInertValue(): TransformedValueT = transform(
        sourceCell.retrieveInertValue(),
    )
}

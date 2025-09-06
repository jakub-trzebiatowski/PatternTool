package dev.toolkt.reactive_v4.cell.vertices

internal class Map3InertCellVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
    private val sourceCellVertex1: InertCellVertex<ValueT1>,
    private val sourceCellVertex2: InertCellVertex<ValueT2>,
    private val sourceCellVertex3: InertCellVertex<ValueT3>,
    private val transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun retrieveInertValue(): TransformedValueT = transform(
        sourceCellVertex1.retrieveInertValue(),
        sourceCellVertex2.retrieveInertValue(),
        sourceCellVertex3.retrieveInertValue(),
    )
}

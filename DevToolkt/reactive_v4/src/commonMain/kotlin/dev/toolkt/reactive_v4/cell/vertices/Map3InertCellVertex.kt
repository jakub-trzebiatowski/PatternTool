package dev.toolkt.reactive_v4.cell.vertices

class Map3InertCellVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
    private val sourceCellVertex1: InertCellVertex<ValueT1>,
    private val sourceCellVertex2: InertCellVertex<ValueT2>,
    private val sourceCellVertex3: InertCellVertex<ValueT3>,
    private val transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
) : InertCellVertex<TransformedValueT>() {
    override fun resolveValue(): TransformedValueT = transform(
        sourceCellVertex1.resolveValue(),
        sourceCellVertex2.resolveValue(),
        sourceCellVertex3.resolveValue(),
    )
}

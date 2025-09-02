package dev.toolkt.reactive_v2.cell

internal class MapConstCell<ValueT, TransformedValueT>(
    private val source: ConstCell<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : ConstCell<TransformedValueT>() {
    override val constValue: TransformedValueT
        get() = transform(source.constValue)
}

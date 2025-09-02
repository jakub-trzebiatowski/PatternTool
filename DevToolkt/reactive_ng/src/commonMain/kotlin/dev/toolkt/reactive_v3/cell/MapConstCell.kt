package dev.toolkt.reactive_v3.cell

internal class MapConstCell<ValueT, TransformedValueT>(
    private val source: ConstCell<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : ConstCell<TransformedValueT>() {
    override val constValue: TransformedValueT
        get() = transform(source.constValue)
}

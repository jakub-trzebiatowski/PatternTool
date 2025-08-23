package dev.toolkt.reactive.cell.vertex

internal class InherentStateVertex<ValueT>(
    initialValue: ValueT,
) : StateVertex<ValueT>() {
    private var mutableValue: ValueT = initialValue

    fun updateValue(
        newValue: ValueT,
    ) {
        mutableValue = newValue
    }

    override fun getCurrentValue(): ValueT = mutableValue
}

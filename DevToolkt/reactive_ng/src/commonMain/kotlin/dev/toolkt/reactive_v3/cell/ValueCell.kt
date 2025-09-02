package dev.toolkt.reactive_v3.cell

internal data class ValueCell<ValueT>(
    override val constValue: ValueT,
) : ConstCell<ValueT>()

package dev.toolkt.reactive_v2.cell

internal data class ValueCell<ValueT>(
    override val constValue: ValueT,
) : ConstCell<ValueT>()

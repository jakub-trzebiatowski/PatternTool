package dev.toolkt.reactive_v2.cell

sealed interface ConstCell<out ValueT> : Cell<ValueT> {
    val constValue: ValueT
}

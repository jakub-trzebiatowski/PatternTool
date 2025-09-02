package dev.toolkt.reactive_v3.cell

internal abstract class ConstCell<out ValueT> : Cell<ValueT> {
    abstract val constValue: ValueT
}

package dev.toolkt.reactive_v2.cell

internal abstract class ConstCell<out ValueT> : Cell<ValueT> {
    abstract val constValue: ValueT
}

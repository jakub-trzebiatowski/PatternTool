package dev.toolkt.reactive_v2.cell

internal abstract class Observer<ValueT> {
    abstract fun handleUpdate(
        newValue: ValueT,
    )
}

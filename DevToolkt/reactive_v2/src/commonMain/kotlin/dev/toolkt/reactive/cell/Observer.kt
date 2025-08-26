package dev.toolkt.reactive.cell

internal abstract class Observer<ValueT> {
    abstract fun handleUpdate(
        newValue: ValueT,
    )
}

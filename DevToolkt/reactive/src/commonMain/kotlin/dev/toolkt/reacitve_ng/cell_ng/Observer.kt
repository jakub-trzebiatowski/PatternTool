package dev.toolkt.reacitve_ng.cell_ng

internal abstract class Observer<ValueT> {
    abstract fun handleUpdate(
        newValue: ValueT,
    )
}

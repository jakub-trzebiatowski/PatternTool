package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.PropagationOperation

internal abstract class Observer<ValueT> {
    @PropagationOperation
    abstract fun handleUpdate(
        newValue: ValueT,
    )
}

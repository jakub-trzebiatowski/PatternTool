package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.reactive_v3.PropagationOperation
import dev.toolkt.reactive_v3.Transaction

internal abstract class Observer<ValueT> {
    @PropagationOperation
    abstract fun handleUpdate(
        propagationContext: Transaction.PropagationContext,
        valueUpdate: CellImpl.ValueUpdate<ValueT>?,
        isFreezing: Boolean,
    )
}

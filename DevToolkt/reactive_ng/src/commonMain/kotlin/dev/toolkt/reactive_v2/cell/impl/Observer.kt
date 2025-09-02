package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.PropagationOperation
import dev.toolkt.reactive_v2.Transaction

internal abstract class Observer<ValueT> {
    @PropagationOperation
    abstract fun handleUpdate(
        propagationContext: Transaction.PropagationContext,
        valueUpdate: CellImpl.ValueUpdate<ValueT>?,
        isFreezing: Boolean,
    )
}

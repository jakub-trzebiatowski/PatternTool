package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.ExternalOperation
import dev.toolkt.reactive_v2.Transaction

internal class MutableCellImpl<ValueT>(
    initialValue: ValueT,
) : StatefulCellBaseImpl<ValueT>(
    initialValue = initialValue,
) {
    @ExternalOperation
    fun setExternally(
        newValue: ValueT,
    ) {
        Transaction.propagate { propagationContext ->
            updateValue(
                propagationContext = propagationContext,
                valueUpdate = ValueUpdate(
                    newValue = newValue,
                ),
                isFreezing = false,
            )
        }
    }

    override fun resolve(): CellImpl<ValueT> = this

    override val isFrozen: Boolean
        get() = false
}

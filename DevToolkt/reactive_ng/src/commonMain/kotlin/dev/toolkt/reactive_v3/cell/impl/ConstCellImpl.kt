package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.Pin

internal class ConstCellImpl<ValueT>(
    val constValue: ValueT,
) : CellImpl<ValueT>() {
    override fun storeNewValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        TODO("Not yet implemented")
    }

    override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Pin? = null

    override fun resolve(): CellImpl<ValueT> = this

    override val isFrozen: Boolean = true

    override fun sampleOldValue(): ValueT = constValue
}

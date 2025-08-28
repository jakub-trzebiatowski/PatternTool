package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction

internal interface Observation<ValueT> {
    val linkedOrigin: CellImpl<ValueT>

    fun relink(
        newOrigin: ManagedCellImpl<ValueT>,
    )

    fun observe(
        rewiringContext: Transaction.RewiringContext,
    )

    fun unobserve(
        rewiringContext: Transaction.RewiringContext,
    ): CellImpl<ValueT>
}

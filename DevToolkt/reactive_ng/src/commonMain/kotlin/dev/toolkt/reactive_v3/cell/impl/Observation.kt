package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.reactive_v3.Transaction

internal interface Observation<ValueT> {
    val linkedOrigin: CellImpl<ValueT>

    fun relink(
        newOrigin: CellImpl<ValueT>,
    )

    fun observe(
        rewiringContext: Transaction.RewiringContext,
    )

    fun unobserve(
        rewiringContext: Transaction.RewiringContext,
    ): CellImpl<ValueT>
}

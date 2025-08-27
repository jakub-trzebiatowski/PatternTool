package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.RewiringOperation
import dev.toolkt.reactive_v2.Transaction

internal interface Observation<ValueT> {
    val linkedOrigin: CellBaseImpl<ValueT>

//    val observer: Observer<ValueT>

    @RewiringOperation
    fun unobserve(
        context: Transaction.RewiringContext,
    ): CellBaseImpl<ValueT>
}

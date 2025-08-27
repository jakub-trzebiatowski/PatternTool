package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.RewiringOperation

internal interface Observation<ValueT> {
    val linkedOrigin: CellImpl<ValueT>

    val observer: Observer<ValueT>

    @RewiringOperation
    fun unobserve(): CellImpl<ValueT>
}

package dev.toolkt.reactive_v2.cell

internal interface Observation<ValueT> {
    val linkedOrigin: CellImpl<ValueT>

    val observer: Observer<ValueT>

    fun unobserve(): CellImpl<ValueT>
}

internal interface Pin {
    fun unpin()
}

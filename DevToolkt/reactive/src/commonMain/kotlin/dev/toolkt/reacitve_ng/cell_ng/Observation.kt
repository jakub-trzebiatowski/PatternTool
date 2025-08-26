package dev.toolkt.reacitve_ng.cell_ng

internal interface Observation<ValueT> {
    val linkedOrigin: CellImpl<ValueT>

    val observer: Observer<ValueT>

    fun unobserve(): CellImpl<ValueT>
}

internal interface Pin {
    fun unpin()
}

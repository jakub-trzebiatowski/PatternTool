package dev.toolkt.reacitve_ng.event_stream_ng

internal interface Observation<ValueT> {
    val linkedOrigin: CellImpl<ValueT>

    val observer: Observer<ValueT>

    fun unobserve(): CellImpl<ValueT>
}

internal interface Pin {
    fun unpin()
}

package dev.toolkt.reacitve_ng.event_stream_ng

interface ObservationLink<ValueT> {
    val currentSource: CellImpl<ValueT>

    fun unobserve(): CellImpl<ValueT>
}

fun <ValueT> ObservationLink<ValueT>.getOldValue(): ValueT {
    TODO("Not yet implemented")
}

interface PinLink {
    fun unpin()
}

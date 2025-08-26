package dev.toolkt.reacitve_ng.event_stream_ng

interface CellNg<ValueT> {
    val impl: CellImpl<ValueT>
}

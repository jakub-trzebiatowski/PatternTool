package dev.toolkt.reacitve_ng.event_stream_ng

internal abstract class Observer<ValueT> {
    abstract fun handleUpdate(
        newValue: ValueT,
    )
}

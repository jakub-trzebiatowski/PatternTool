package dev.toolkt.reacitve_ng.event_stream_ng

internal abstract class Subscriber<in EventT> {
    abstract fun handleEvent(
        event: EventT,
    )
}

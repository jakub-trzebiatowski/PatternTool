package dev.toolkt.reactive.event_stream

internal abstract class Subscriber<in EventT> {
    abstract fun handleEvent(
        event: EventT,
    )
}

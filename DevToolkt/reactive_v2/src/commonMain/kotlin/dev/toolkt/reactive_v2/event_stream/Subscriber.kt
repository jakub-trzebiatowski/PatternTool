package dev.toolkt.reactive_v2.event_stream

internal abstract class Subscriber<in EventT> {
    abstract fun handleEvent(
        event: EventT,
    )
}

package dev.toolkt.reactive.event_stream

internal class EventEmitterImpl<EventT> private constructor() : EventStreamImpl<EventT>() {
    override fun onFirstSubscriberAdded() {
        TODO("Not yet implemented")
    }

    override fun onLastSubscriberRemoved() {
        TODO("Not yet implemented")
    }
}

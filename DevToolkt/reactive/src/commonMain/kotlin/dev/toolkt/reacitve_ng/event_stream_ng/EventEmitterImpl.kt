package dev.toolkt.reacitve_ng.event_stream_ng

class EventEmitterImpl<EventT> private constructor() : EventStreamImpl<EventT>() {
    override fun onFirstSubscriberAdded() {
        TODO("Not yet implemented")
    }

    override fun onLastSubscriberRemoved() {
        TODO("Not yet implemented")
    }
}

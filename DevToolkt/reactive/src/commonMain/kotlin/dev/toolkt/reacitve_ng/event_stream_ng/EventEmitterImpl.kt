package dev.toolkt.reacitve_ng.event_stream_ng

class EventEmitterImpl<EventT> private constructor() : EventStreamImpl<EventT>() {
    override fun subscribe(
        listener: LinkedListener<EventT>,
    ): SubscriptionLink<EventT> {
        TODO("Not yet implemented")
    }
}

package dev.toolkt.reacitve_ng.event_stream_ng

interface SubscriptionLink<EventT> {
    val currentSource: EventStreamImpl<EventT>

    fun unsubscribe(): EventStreamImpl<EventT>
}

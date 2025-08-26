package dev.toolkt.reacitve_ng.event_stream_ng

internal interface SubscriptionNg<EventT> {
    val linkedOrigin: EventStreamImpl<EventT>

    val subscriber: Subscriber<EventT>

    fun unsubscribe(): EventStreamImpl<EventT>
}

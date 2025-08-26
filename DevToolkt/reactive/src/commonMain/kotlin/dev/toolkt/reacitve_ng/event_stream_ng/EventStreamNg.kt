package dev.toolkt.reacitve_ng.event_stream_ng

interface EventStreamNg<EventT> {
    val impl: EventStreamImpl<EventT>
}

package dev.toolkt.reactive_v2.event_stream.test_utils

import dev.toolkt.reactive_v2.ExternalEventSink
import dev.toolkt.reactive_v2.event_stream.EventStream
import dev.toolkt.reactive_v2.event_stream.ProperEventStream
import dev.toolkt.reactive_v2.event_stream.pour

class EventStreamVerifier<EventT> private constructor(
    private val eventCollector: EventCollector<EventT>,
) {
    companion object {
        fun <EventT> listenForever(
            eventStream: EventStream<EventT>,
        ): EventStreamVerifier<EventT> {
            val eventCollector = EventCollector<EventT>()

            // Ignore the returned handle
            eventStream.pour(
                externalSink = eventCollector,
            )

            return EventStreamVerifier(
                eventCollector = eventCollector,
            )
        }
    }

    fun removeReceivedEvents(): List<EventT> = eventCollector.removeCollectedEvents()
}

private class EventCollector<EventT> : ExternalEventSink<EventT> {
    private val collectedEvents = mutableListOf<EventT>()

    override fun consumeEvent(event: EventT) {
        collectedEvents.add(event)
    }

    fun removeCollectedEvents(): List<EventT> {
        val events = collectedEvents.toList()

        collectedEvents.clear()

        return events
    }
}

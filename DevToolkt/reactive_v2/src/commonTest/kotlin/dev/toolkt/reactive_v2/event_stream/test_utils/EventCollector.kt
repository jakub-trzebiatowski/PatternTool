package dev.toolkt.reactive_v2.event_stream.test_utils

import dev.toolkt.reactive_v2.ExternalEventSink

class EventCollector<EventT> : ExternalEventSink<EventT> {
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

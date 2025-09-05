package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.StatelessEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex.Listener
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.SilentEventStreamVertex

class EventStreamVerifier<EventT> internal constructor(
    initialSourceEventStream: AudibleEventStreamVertex<EventT>,
) {
    private var sourceEventStream: EventStreamVertex<EventT> = initialSourceEventStream

    private val receivedEvents = mutableListOf<EventT>()

    private val listener = object : Listener<EventT> {
        override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            receivedEvents.add(event)
        }

        override fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream = targetEventStream
        }
    }

    fun removeReceivedEvents(): List<EventT> {
        val receivedEvents = this.receivedEvents.toList()

        this.receivedEvents.clear()

        return receivedEvents
    }

    fun resume() {
        when (val sourceEventStream = this.sourceEventStream) {
            is AudibleEventStreamVertex -> {
                sourceEventStream.addListener(
                    listener = listener,
                )
            }

            SilentEventStreamVertex -> {}
        }
    }

    fun pause() {
        when (val sourceEventStream = this.sourceEventStream) {
            is AudibleEventStreamVertex -> {
                sourceEventStream.removeListener(
                    listener = listener,
                )
            }

            SilentEventStreamVertex -> {}
        }
    }
}

fun <EventT> EventStream<EventT>.verify(): EventStreamVerifier<EventT>? = when (val vertex = this.vertex) {
    is AudibleEventStreamVertex -> {
        EventStreamVerifier(
            initialSourceEventStream = vertex,
        )
    }

    SilentEventStreamVertex -> null
}

fun <EventT> EventStream<EventT>.verifyResumed(): EventStreamVerifier<EventT>? = verify()?.apply {
    resume()
}

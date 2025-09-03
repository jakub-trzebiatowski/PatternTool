package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex

class EventStreamVerifier<EventT> internal constructor(
    initialSourceEventStream: AudibleEventStreamVertex<EventT>,
) {
    sealed interface Message

    data class EventMessage<EventT>(
        val event: EventT,
    ) : Message

    data class RedirectionMessage<EventT>(
        val targetEventStream: EventStreamVertex<EventT>,
    ) : Message

    private var sourceEventStream: EventStreamVertex<EventT> = initialSourceEventStream

    val currentSourceEventStream: EventStreamVertex<EventT>
        get() = sourceEventStream

    private val receivedEvents = mutableListOf<EventT>()

    private val listener = object : AudibleEventStreamVertex.Listener<EventT> {
        override fun handleEvent(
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
        (sourceEventStream as? AudibleEventStreamVertex<EventT>)?.addListener(
            listener = listener,
        )
    }

    fun pause() {
        (sourceEventStream as? AudibleEventStreamVertex<EventT>)?.removeListener(
            listener = listener,
        )
    }
}

fun <EventT> EventStream<EventT>.verify(): EventStreamVerifier<EventT>? =
    (this.vertex as? AudibleEventStreamVertex<EventT>)?.let {
        EventStreamVerifier(
            initialSourceEventStream = it,
        )
    }

fun <EventT> EventStream<EventT>.verifyResumed(): EventStreamVerifier<EventT>? = verify()?.apply {
    resume()
}

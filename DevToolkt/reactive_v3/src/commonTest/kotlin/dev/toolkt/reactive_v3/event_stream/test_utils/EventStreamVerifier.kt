package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertexBase
import dev.toolkt.reactive_v3.event_stream.vertices.StatelessEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertexBase.Listener
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex

class EventStreamVerifier<EventT> internal constructor(
    initialSourceEventStream: AudibleEventStreamVertexBase<EventT>,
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
        (sourceEventStream as? StatelessEventStreamVertex<EventT>)?.addListener(
            listener = listener,
        )
    }

    fun pause() {
        (sourceEventStream as? StatelessEventStreamVertex<EventT>)?.removeListener(
            listener = listener,
        )
    }
}

fun <EventT> EventStream<EventT>.verify(): EventStreamVerifier<EventT>? =
    (this.vertex as? StatelessEventStreamVertex<EventT>)?.let {
        EventStreamVerifier(
            initialSourceEventStream = it,
        )
    }

fun <EventT> EventStream<EventT>.verifyResumed(): EventStreamVerifier<EventT>? = verify()?.apply {
    resume()
}

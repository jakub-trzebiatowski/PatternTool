package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.event_stream.LiveEventStream
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex

internal class FakeSourceEventStream<EventT> : LiveEventStream<EventT>() {
    private inner class FakeSourceEventStreamVertex : AudibleEventStreamVertex<EventT>() {
        override fun refresh(): EventStreamVertex<EventT> = this

        override fun resume() {
        }

        override fun pause() {
        }

        fun propagateEventExternally(event: EventT) {
            propagateEvent(event = event)
        }
    }

    private val fakeVertex = FakeSourceEventStreamVertex()

    override val vertex: EventStreamVertex<EventT>
        get() = fakeVertex

    fun emitExternally(event: EventT) {
        fakeVertex.propagateEventExternally(
            event = event,
        )
    }

    val listenerCount: Int
        get() = fakeVertex.listenerCount
}

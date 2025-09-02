package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.event_stream.test_utils.EventStreamVerifier
import dev.toolkt.reactive_v2.event_stream.test_utils.FakeEventStreamSource
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class EventStreamMapTests {
    @Test
    fun testMap_resumed() {
        val eventSource = FakeEventStreamSource<Int>()

        // TODO: Verify that the transforming function is not called without
        //  subscribers
        val mappedStream = eventSource.map { "$it" }

        val streamVerifier = EventStreamVerifier.listenForever(
            eventStream = mappedStream,
        )

        assertTrue(
            actual = eventSource.hasListeners,
        )

        eventSource.emitExternally(1)

        assertEquals(
            expected = listOf("1"),
            actual = streamVerifier.removeReceivedEvents(),
        )

        eventSource.emitExternally(2)

        assertEquals(
            expected = listOf("2"),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }
}

private fun <EventT> ProperEventStream<EventT>.emitExternally(event: EventT) {
    TODO()
}

private val <EventT> ProperEventStream<EventT>.hasListeners: Boolean
    get() = TODO()

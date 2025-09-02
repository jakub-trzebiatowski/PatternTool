package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v2.event_stream.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamMapTests {
    @Test
    fun testMap() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        // TODO: Verify that the transforming function is not called without
        //  subscribers
        val mappedStream = eventEmitter.map { "$it" }

        val streamVerifier = EventStreamVerifier.listenForever(
            eventStream = mappedStream,
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = listOf("1"),
            actual = streamVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = listOf("2"),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }
}

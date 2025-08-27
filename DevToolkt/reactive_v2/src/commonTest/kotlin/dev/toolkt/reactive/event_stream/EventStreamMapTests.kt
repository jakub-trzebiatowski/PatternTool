package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.event_stream.test_utils.EventCollector
import dev.toolkt.reactive.event_stream.test_utils.EventDistributor
import dev.toolkt.reactive.wrap
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamMapTests {
    @Test
    fun testMap() {
        val eventDistributor = EventDistributor<Int>()

        val mappedStream = eventDistributor.wrap().map { "$it" }

        val eventCollector = EventCollector<String>()

        mappedStream.pour(
            externalSink = eventCollector,
        )

        eventDistributor.distribute(1)

        assertEquals(
            expected = listOf("1"),
            actual = eventCollector.removeCollectedEvents(),
        )

        eventDistributor.distribute(2)

        assertEquals(
            expected = listOf("2"),
            actual = eventCollector.removeCollectedEvents(),
        )
    }
}

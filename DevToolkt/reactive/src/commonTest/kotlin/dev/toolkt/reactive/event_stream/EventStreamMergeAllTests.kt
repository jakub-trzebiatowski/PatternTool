package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamMergeAllTests {
    @Test
    fun testMergeAll() {
        val eventEmitter0 = EventEmitter.createExternally<Int>()
        val eventEmitter1 = EventEmitter.createExternally<Int>()
        val eventEmitter2 = EventEmitter.createExternally<Int>()

        val mergeStream = EventStream.mergeAll(
            eventEmitter0,
            eventEmitter1,
            eventEmitter2,
        )

        val streamVerifier = EventStreamVerifier.listenForever(eventStream = mergeStream)

        eventEmitter0.emitExternally(10)
        eventEmitter1.emitExternally(20)
        eventEmitter2.emitExternally(30)

        assertEquals(
            expected = listOf(
                10,
                20,
                30,
            ),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }
}

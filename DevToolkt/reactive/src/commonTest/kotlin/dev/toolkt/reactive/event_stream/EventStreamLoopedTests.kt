package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.effect.Moments
import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamLoopedTests {
    @Test
    fun testLooped() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val loopedStream = Moments.external {
            EventStream.looped { loopedStream: EventStream<String> ->
                Pair(
                    loopedStream,
                    eventEmitter.map { it.toString() },
                )
            }
        }

        val streamVerifier = EventStreamVerifier.listenForever(
            eventStream = loopedStream,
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

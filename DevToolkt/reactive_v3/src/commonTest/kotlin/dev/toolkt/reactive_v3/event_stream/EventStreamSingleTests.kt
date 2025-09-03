package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class EventStreamSingleTests {
    @Test
    fun testSingle_basic() = runTestDefault {
        val eventSource = EventEmitter.createExternally<Int>()

        val singleEventStream = Moments.external {
            eventSource.single()
        }

        val streamVerifier = assertNotNull(
            actual = singleEventStream.verify(),
        )

        // Verify that the upstream listener was added although there are no downstream observers
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        streamVerifier.resume()

        // Verify that adding the first listener didn't affect the number of upstream listeners
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        streamVerifier.pause()

        // Verify that removing the last listener didn't remove the upstream listener
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )
    }

    @Test
    fun testSingle_caught() = runTestDefault {
        val eventSource = EventEmitter.createExternally<Int>()

        val singleEventStream = Moments.external {
            eventSource.single()
        }

        val streamVerifier = assertNotNull(
            actual = singleEventStream.verifyResumed(),
        )

        // Emit the single event from the source stream
        eventSource.emitExternally(10)

        // Verify that the upstream listener was removed
        assertEquals(
            expected = 0,
            actual = eventSource.listenerCount,
        )

        // Verify that the single event was received
        assertEquals(
            expected = listOf(10),
            actual = streamVerifier.removeReceivedEvents(),
        )

        // Emit an extraneous event from the source stream
        eventSource.emitExternally(20)

        // Verify that the extraneous event was not propagated
        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }

    @Test
    fun testSingle_missed() = runTestDefault {
        val eventSource = EventEmitter.createExternally<Int>()

        val singleEventStream = Moments.external {
            eventSource.single()
        }

        val streamVerifier = assertNotNull(
            actual = singleEventStream.verify(),
        )

        // Emit the single event from the source stream
        eventSource.emitExternally(10)

        // Add the downstream listener after the single event was emitted
        streamVerifier.resume()

        // Verify that the single event wasn't cached or something like that
        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )

        // Verify that no upstream listener was added
        assertEquals(
            expected = 0,
            actual = eventSource.listenerCount,
        )

        // Emit an extraneous event from the source stream
        eventSource.emitExternally(20)

        // Verify that the extraneous event was not propagated
        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }
}

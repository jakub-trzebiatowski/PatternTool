package dev.toolkt.reactive_v4.event_stream

import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v4.Moments
import dev.toolkt.reactive_v4.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v4.event_stream.test_utils.verify
import dev.toolkt.reactive_v4.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * The tested event stream should emit the first event that its source
 * event stream emits after the tested event is created and shouldn't
 * produce any more events ever.
 *
 * TODO:
 * - Source event stream termination test
 * - Source (divert) event stream succession, verify that no reference is kept to the initial vertex
 */
class EventStreamSingleTests {
    /**
     * Merely creating a tested event stream affects its source event stream.
     */
    @Test
    fun testSingle_construction() = runTestDefault {
        val eventSource = EventEmitter.createExternally<Int>()

        Moments.external {
            eventSource.single()
        }

        // Verify that the upstream listener was added although there are no downstream listeners
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )
    }

    /**
     * A scenario when the downstream listener is added before the single event is emitted.
     */
    @Test
    fun testSingle_propagation_caught() = runTestDefault {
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

    /**
     * A scenario when the downstream listener is added after the single event is emitted.
     */
    @Test
    fun testSingle_propagation_missed() = runTestDefault {
        val eventSource = EventEmitter.createExternally<Int>()

        val singleEventStream = Moments.external {
            eventSource.single()
        }

        // Emit the single event from the source stream
        eventSource.emitExternally(10)

        // Add the downstream listener after the single event was emitted
        val streamVerifier = assertNotNull(
            actual = singleEventStream.verifyResumed(),
        )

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

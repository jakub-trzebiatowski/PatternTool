package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v3.event_stream.test_utils.EventStreamVerifier
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class EventStreamSingleTests {
    @Test
    fun testSingle_caught() = runTestDefault {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val singleEventStream = Moments.external {
            eventEmitter.single()
        }

        val streamVerifier = assertNotNull(
            actual = singleEventStream.verifyResumed(),
        )

        // Verify that the single event stream subscribed to the source stream
        assertTrue(
            actual = eventEmitter.hasListeners,
        )

        // Emit the single event from the source stream
        eventEmitter.emitExternally(10)

        // Verify that the single event stream unsubscribed from the source stream
        // after the single event was emitted
        assertFalse(
            actual = eventEmitter.hasListeners,
        )

        // Verify that the single event was received
        assertEquals(
            expected = listOf(10),
            actual = streamVerifier.removeReceivedEvents(),
        )

        // Emit another event from the source stream
        eventEmitter.emitExternally(20)

        // Verify that the new event was ignored
        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }

    @Test
    fun testSingle_missed() = runTestDefault {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val singleEventStream = Moments.external {
            eventEmitter.single()
        }

        // Verify that the single event stream subscribed to the source stream,
        // proving that it's active even without any listeners
        assertTrue(
            actual = eventEmitter.hasListeners,
        )

        // Emit the single event (it is missed, as there are no listeners yet)
        eventEmitter.emitExternally(10)

        // Verify that the single event stream unsubscribed from the source stream
        // after the single event was emitted (even without listeners)
        assertFalse(
            actual = eventEmitter.hasListeners,
        )

        // Start listening before the single event is emitted
        val streamVerifier = assertNotNull(
            actual = singleEventStream.verifyResumed(),
        )

        // Verify that the source stream still has no listeners, even after we
        // started listening to it, proving that the single stream is aware that
        // the single event was already emitted.
        assertFalse(
            actual = eventEmitter.hasListeners,
        )

        // Emit another event from the source stream
        eventEmitter.emitExternally(20)

        // Verify that no events were received, proving that the single event
        // stream managed internal state even before we started listening and
        // is not going to emit any events after the single one
        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }
}

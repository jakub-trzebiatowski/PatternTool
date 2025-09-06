package dev.toolkt.reactive_v4.event_stream

import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.test_utils.TransformationVerifier
import dev.toolkt.reactive_v4.event_stream.test_utils.FakeSourceEventStream
import dev.toolkt.reactive_v4.event_stream.test_utils.verify
import dev.toolkt.reactive_v4.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * TODO:
 * - Source event stream termination test
 */
class EventStreamMapTests {
    @Test
    fun testMap_basic() = with(PureContext.External) {
        val eventSource = FakeSourceEventStream<Int>()

        val transformationVerifier = TransformationVerifier { it: Int ->
            "$it"
        }

        val mapStream = eventSource.map(transformationVerifier::transform)

        val streamVerifier1 = assertNotNull(
            actual = mapStream.verify(),
        )

        // Verify that the transformation function isn't called up front
        // (it's difficult to imagine what would be the argument, though)
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that no upstream listeners are added when there are no downstream listeners
        assertEquals(
            expected = 0,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(1)

        // Verify that the transformation function isn't called when there are no downstream listeners
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        streamVerifier1.resume()

        // Verify that an upstream listener is added when the first downstream listener is added
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(2)

        // Verify that the transformation function isn't called more than it needs to
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that the event is propagated to the listener
        assertEquals(
            expected = listOf("2"),
            actual = streamVerifier1.removeReceivedEvents(),
        )

        val streamVerifier2 = assertNotNull(
            actual = mapStream.verifyResumed()
        )

        // Verify that another downstream listener doesn't cause another upstream listener to be added
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(3)

        // Verify that the transformation function isn't called more than it needs to (even if there are multiple
        // listeners)
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that the event is propagated to all listeners

        assertEquals(
            expected = listOf("3"),
            actual = streamVerifier1.removeReceivedEvents(),
        )

        assertEquals(
            expected = listOf("3"),
            actual = streamVerifier2.removeReceivedEvents(),
        )

        streamVerifier1.pause()

        // Verify that removing a single downstream listener doesn't remove the upstream listener
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(4)

        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier1.removeReceivedEvents(),
        )

        assertEquals(
            expected = listOf("4"),
            actual = streamVerifier2.removeReceivedEvents(),
        )

        streamVerifier2.pause()

        // Verify that removing the last downstream listener removes the upstream listener
        assertEquals(
            expected = 0,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(5)

        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier1.removeReceivedEvents(),
        )

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier2.removeReceivedEvents(),
        )
    }
}

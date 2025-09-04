package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.cell.sampleExternally
import dev.toolkt.reactive_v3.event_stream.test_utils.FakeSourceEventStream
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class EventStreamHoldTests {
    /**
     * Merely creating a tested cell affects its source event stream.
     */
    @Test
    fun testHold_construction() {
        val eventSource = FakeSourceEventStream<Int>()

        Moments.external {
            eventSource.hold(initialValue = 0)
        }

        // Verify that the upstream listener was added although there are no downstream observers
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )
    }

    @Test
    fun testHold_sampling() {
        val eventSource = FakeSourceEventStream<Int>()

        val holdCell = Moments.external {
            eventSource.hold(initialValue = 10)
        }

        // Sample the initial value
        assertEquals(
            expected = 10,
            actual = holdCell.sampleExternally(),
        )

        // Emit a new source value
        eventSource.emitExternally(20)

        // Sample the new value
        assertEquals(
            expected = 20,
            actual = holdCell.sampleExternally(),
        )
    }

    @Test
    fun testHold_propagation() {
        val eventSource = FakeSourceEventStream<Int>()

        val holdCell = Moments.external {
            eventSource.hold(initialValue = 10)
        }

        val cellVerifier = assertNotNull(
            actual = holdCell.verify(),
        )

        // Emit a new source value
        eventSource.emitExternally(20)

        // Verify that the new value is propagated to the observer
        assertEquals(
            expected = listOf(20),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        // Emit a new source value (again)
        eventSource.emitExternally(30)

        // Verify that the new value is propagated to the observer
        assertEquals(
            expected = listOf(30),
            actual = cellVerifier.removeReceivedNewValues(),
        )
    }
}

package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.cell.sampleExternally
import dev.toolkt.reactive_v3.event_stream.test_utils.FakeSourceEventStream
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class EventStreamHoldTests {
    @Test
    fun testHold_basic() {
        val eventSource = FakeSourceEventStream<Int>()

        val holdCell = Moments.external {
            eventSource.hold(initialValue = 0)
        }

        val cellVerifier = assertNotNull(
            actual = holdCell.verify(),
        )

        // Verify that the upstream listener was added although there are no downstream observers
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(10)

        // Verify that the held value is maintained even when there are no downstream observers
        assertEquals(
            expected = 10,
            actual = holdCell.sampleExternally(),
        )

        cellVerifier.activate()

        // Verify that adding the first observer didn't affect the number of upstream listeners
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(20)

        // Verify that the held value is maintained (now with observers)
        assertEquals(
            expected = 20,
            actual = holdCell.sampleExternally(),
        )

        // Verify that the new value is propagated to the observer
        assertEquals(
            expected = listOf(20),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        cellVerifier.deactivate()

        // Verify that removing the last observer didn't remove the upstream listener
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )

        eventSource.emitExternally(30)

        // Verify that the held value is maintained (again without observers)
        assertEquals(
            expected = 30,
            actual = holdCell.sampleExternally(),
        )
    }
}

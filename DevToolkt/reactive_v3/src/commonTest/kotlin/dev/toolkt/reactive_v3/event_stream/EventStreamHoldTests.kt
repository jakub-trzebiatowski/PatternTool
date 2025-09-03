package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.sampleExternally
import dev.toolkt.reactive_v3.cell.updatedValues
import dev.toolkt.reactive_v3.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class EventStreamHoldTests {
    @Test
    fun testHold_subscribed() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val heldCell = Transaction.execute {
            eventEmitter.hold(initialValue = 0)
        }

        val streamVerifier = assertNotNull(
            actual = heldCell.updatedValues.verifyResumed(),
        )

        assertEquals(
            expected = 0,
            actual = heldCell.sampleExternally(),
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = 1,
            actual = heldCell.sampleExternally(),
        )

        assertEquals(
            expected = listOf(1),
            actual = streamVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = 2,
            actual = heldCell.sampleExternally(),
        )

        assertEquals(
            expected = listOf(2),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }


    @Test
    fun testHold_nonSubscribed() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val heldCell = Transaction.execute {
            eventEmitter.hold(initialValue = 0)
        }

        assertEquals(
            expected = 0,
            actual = heldCell.sampleExternally(),
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = 1,
            actual = heldCell.sampleExternally(),
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = 2,
            actual = heldCell.sampleExternally(),
        )
    }
}

package dev.toolkt.reactive.event_stream

import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.test_utils.ensureCollected
import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive.cell.holdExternally
import dev.toolkt.reactive.cell.sampleExternally
import dev.toolkt.reactive.test_utils.CellVerifier
import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamHoldTests {
    @Test
    fun testHold_listened() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val heldCell = eventEmitter.holdExternally(0)

        val cellVerifier = CellVerifier.listenForever(
            cell = heldCell,
        )

        assertEquals(
            expected = 0,
            actual = cellVerifier.getCurrentValue(),
        )

        assertEquals(
            expected = emptyList(),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        eventEmitter.emitExternally(2)

        eventEmitter.emitExternally(3)

        assertEquals(
            expected = 3,
            actual = cellVerifier.getCurrentValue(),
        )

        assertEquals(
            expected = listOf(
                2,
                3,
            ),
            actual = cellVerifier.removeReceivedNewValues(),
        )
    }

    @Test
    fun testHold_unlistened() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val heldCell = eventEmitter.holdExternally(0)

        assertEquals(
            expected = 0,
            actual = heldCell.sampleExternally(),
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = 2,
            actual = heldCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = 2,
            actual = heldCell.sampleExternally(),
        )
    }

    // TODO: Move to async tests
    @Test
    fun testHold_newValuesOnly() = runTestDefault {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val (heldCellWeakRef, newValues) = eventEmitter.holdExternally(2).let { heldCell ->
            Pair(
                PlatformWeakReference(heldCell),
                heldCell.newValues,
            )
        }

        ensureCollected(weakRef = heldCellWeakRef)

        val newValuesVerifier = EventStreamVerifier.listenForever(eventStream = newValues)

        eventEmitter.emitExternally(10)

        assertEquals(
            expected = listOf(10),
            actual = newValuesVerifier.removeReceivedEvents(),
        )
    }
}

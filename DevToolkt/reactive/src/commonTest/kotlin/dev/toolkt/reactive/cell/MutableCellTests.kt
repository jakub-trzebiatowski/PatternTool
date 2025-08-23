package dev.toolkt.reactive.cell

import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class MutableCellTests {
    @Test
    fun testMutableCell() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val changesVerifier = EventStreamVerifier.listenForever(eventStream = mutableCell.changes)

        assertEquals(
            expected = 0,
            actual = mutableCell.currentValueUnmanaged,
        )

        mutableCell.setExternally(1)

        assertEquals(
            expected = 1,
            actual = mutableCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(
                Cell.Change(
                    oldValue = 0,
                    newValue = 1,
                ),
            ),
            actual = changesVerifier.removeReceivedEvents(),
        )

        mutableCell.setExternally(2)

        assertEquals(
            expected = 2,
            actual = mutableCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(
                Cell.Change(
                    oldValue = 1,
                    newValue = 2,
                ),
            ),
            actual = changesVerifier.removeReceivedEvents(),
        )
    }
}

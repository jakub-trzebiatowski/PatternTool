package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class CellSwitchTests {
    @Test
    fun testSwitch_basic() {
        val innerCell1 = FakeSourceCell(
            initialValue = 10,
        )

        val innerCell2 = FakeSourceCell(
            initialValue = 20,
        )

        val outerCell = FakeSourceCell(
            initialValue = innerCell1,
        )

        val switchCell = Cell.switch(outerCell)

        val cellVerifier1 = assertNotNull(
            actual = switchCell.verify(),
        )

        // Verify that no upstream observers are added when there are no downstream observers

        assertEquals(
            expected = 0,
            actual = outerCell.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = innerCell1.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = innerCell2.observerCount,
        )

        cellVerifier1.activate()

        // Verify that the upstream observers are added when the first downstream observer is added

        assertEquals(
            expected = 1,
            actual = outerCell.observerCount,
        )

        assertEquals(
            expected = 1,
            actual = innerCell1.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = innerCell2.observerCount,
        )

        assertEquals(
            expected = 10,
            actual = switchCell.sampleExternally(),
        )

        innerCell1.setExternally(
            newValue = 10,
        )

        // Verify that the new value was propagated to the observer
        assertEquals(
            expected = listOf(10),
            actual = cellVerifier1.removeReceivedNewValues(),
        )

        assertEquals(
            expected = 10,
            actual = switchCell.sampleExternally(),
        )
    }
}

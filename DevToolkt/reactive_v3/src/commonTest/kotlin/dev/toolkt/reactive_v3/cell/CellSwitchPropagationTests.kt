package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class CellSwitchPropagationTests {
    /**
     * When the (initial) inner cell updates, its new value should be propagated to the downstream observers.
     */
    @Test
    fun testSwitch_propagation_initialInnerCellUpdate() {
        val innerCell = FakeSourceCell(
            initialValue = 10,
        )

        val outerCell = FakeSourceCell(
            initialValue = innerCell,
        )

        val switchCell = Cell.switch(outerCell)

        val cellVerifier = assertNotNull(
            actual = switchCell.verifyActivated(),
        )

        // Reset the probing count to ignore any probing performed during the activation
        outerCell.getAndResetProbingCount()

        fun testPropagation(
            newValue: Int,
        ) {
            // Update the inner cell
            innerCell.setExternally(
                newValue = newValue,
            )

            // Verify that the dependencies weren't probed

            assertEquals(
                expected = 0,
                actual = outerCell.getAndResetProbingCount(),
            )

            assertEquals(
                expected = 0,
                actual = innerCell.getAndResetProbingCount(),
            )

            // Verify that the new value was propagated to the observers
            assertEquals(
                expected = listOf(newValue),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }

        testPropagation(newValue = 11)

        testPropagation(newValue = 12)

        testPropagation(newValue = 13)
    }

    /**
     * When the outer cell updates (to the new inner cell), the current value of the new inner cell should be propagated
     * to the downstream observers.
     */
    @Test
    fun testSwitch_propagation_outerCellUpdate() {
        val innerCell1 = FakeSourceCell(
            initialValue = 10,
        )

        val innerCell2 = FakeSourceCell(
            initialValue = 20,
        )

        val innerCell3 = FakeSourceCell(
            initialValue = 30,
        )

        val outerCell = FakeSourceCell(
            initialValue = innerCell1,
        )

        val switchCell = Cell.switch(outerCell)

        val cellVerifier = assertNotNull(
            actual = switchCell.verifyActivated(),
        )

        // Reset the probing count to ignore any probing performed during the activation
        outerCell.getAndResetProbingCount()

        fun testPropagation(
            oldInnerCell: FakeSourceCell<Int>,
            newInnerCell: FakeSourceCell<Int>,
            expectedNewValue: Int,
        ) {
            // Update the inner cell
            outerCell.setExternally(
                newValue = newInnerCell,
            )

            // Verify that the outer cell wasn't probed
            assertEquals(
                expected = 0,
                actual = outerCell.getAndResetProbingCount(),
            )

            // Verify that the old inner cell wasn't probed
            assertEquals(
                expected = 0,
                actual = oldInnerCell.getAndResetProbingCount(),
            )

            // Verify that the new inner cell was probed once to learn its current value
            assertEquals(
                expected = 1,
                actual = newInnerCell.getAndResetProbingCount(),
            )

            // Verify that the current value of the new inner cell was propagated to the observers
            assertEquals(
                expected = listOf(expectedNewValue),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }

        testPropagation(
            oldInnerCell = innerCell1,
            newInnerCell = innerCell2,
            expectedNewValue = 20,
        )

        testPropagation(
            oldInnerCell = innerCell2,
            newInnerCell = innerCell3,
            expectedNewValue = 30,
        )
    }

    /**
     * When the (new) inner cell updates, its new value should be propagated to the downstream observers.
     */
    @Test
    fun testSwitch_propagation_newInnerCellUpdate() {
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

        val cellVerifier = assertNotNull(
            actual = switchCell.verifyActivated(),
        )

        // Update the outer cell
        outerCell.setExternally(
            newValue = innerCell2,
        )

        // Reset the probing counts to ignore any probing performed during the activation / outer cell update
        outerCell.getAndResetProbingCount()
        innerCell2.getAndResetProbingCount()

        // Ignore the propagation of the new inner cell's current value
        cellVerifier.removeReceivedNewValues()

        fun testPropagation(
            newValue: Int,
        ) {
            // Update the new inner cell
            innerCell2.setExternally(
                newValue = newValue,
            )

            // Verify that the dependency cells weren't probed

            assertEquals(
                expected = 0,
                actual = outerCell.getAndResetProbingCount(),
            )

            assertEquals(
                expected = 0,
                actual = innerCell1.getAndResetProbingCount(),
            )

            assertEquals(
                expected = 0,
                actual = innerCell2.getAndResetProbingCount(),
            )

            // Verify that the new value of the new inner cell was propagated to the observers
            assertEquals(
                expected = listOf(newValue),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }

        testPropagation(newValue = 21)

        testPropagation(newValue = 22)

        testPropagation(newValue = 23)
    }

    /**
     * Once the outer cell updates to the new inner cell, updates of the old inner cell should no longer be propagated
     * to the downstream observers.
     */
    @Test
    fun testSwitch_propagation_oldInnerCellUpdate() {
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

        val cellVerifier = assertNotNull(
            actual = switchCell.verifyActivated(),
        )

        // Update the outer cell
        outerCell.setExternally(
            newValue = innerCell2,
        )

        // Reset the probing counts to ignore any probing performed during the activation / outer cell update
        outerCell.getAndResetProbingCount()
        innerCell2.getAndResetProbingCount()

        // Ignore the propagation of the new inner cell's current value
        cellVerifier.removeReceivedNewValues()

        // Update the old inner cell
        innerCell1.setExternally(
            newValue = 11,
        )

        // Verify that the dependency cells weren't probed

        assertEquals(
            expected = 0,
            actual = outerCell.getAndResetProbingCount(),
        )

        assertEquals(
            expected = 0,
            actual = innerCell1.getAndResetProbingCount(),
        )

        assertEquals(
            expected = 0,
            actual = innerCell2.getAndResetProbingCount(),
        )

        // Verify that no value was propagated to the observers
        assertEquals(
            expected = listOf(),
            actual = cellVerifier.removeReceivedNewValues(),
        )
    }
}

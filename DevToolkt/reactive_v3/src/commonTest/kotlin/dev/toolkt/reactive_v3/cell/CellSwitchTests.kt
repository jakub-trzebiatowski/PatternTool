package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

// TODO: Succession, diamond propagation
class CellSwitchTests {
    /**
     * Merely creating a tested cell object shouldn't immediately affect its dependencies.
     */
    @Test
    fun testSwitch_creation() {
        val innerCell = FakeSourceCell(
            initialValue = 10,
        )

        val outerCell = FakeSourceCell(
            initialValue = innerCell,
        )

        Cell.switch(outerCell)

        // Verify that no outer cell probing is performed up front
        assertEquals(
            expected = 0,
            actual = outerCell.getAndResetProbingCount(),
        )

        // Verify that no inner cell probing is performed up front
        // Technically speaking, this check is extraneous, as without probing the outer cell, the inner cell shouldn't
        // be known.
        assertEquals(
            expected = 0,
            actual = innerCell.getAndResetProbingCount(),
        )

        // Verify that no upstream observers are added up front.
        // Technically speaking, these checks is extraneous, as without probing the cells, it should be impossible to add observers.

        assertEquals(
            expected = 0,
            actual = outerCell.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = innerCell.observerCount,
        )
    }

    /**
     * When the tested cell vertex is activated, it should add adequate observers to its (current) dependencies.
     * Activation should happen when the first observer is added.
     */
    @Test
    fun testSwitch_activation() {
        fun testCase(
            shouldUpdateOuterCell: Boolean,
        ) {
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

            val innerCell = when {
                shouldUpdateOuterCell -> {
                    outerCell.setExternally(
                        newValue = innerCell2,
                    )

                    innerCell2
                }

                else -> innerCell1
            }

            // Add the first downstream observer
            assertNotNull(
                actual = switchCell.verifyActivated(),
            )

            // Verify that the upstream observers are added when the first downstream observer is added

            assertEquals(
                expected = 1,
                actual = outerCell.observerCount,
            )

            assertEquals(
                expected = 1,
                actual = innerCell.observerCount,
            )

            // Add another downstream observer
            assertNotNull(
                actual = switchCell.verifyActivated(),
            )

            // Verify that no extra upstream observers are added when another downstream observer is added

            assertEquals(
                expected = 1,
                actual = outerCell.observerCount,
            )

            assertEquals(
                expected = 1,
                actual = innerCell.observerCount,
            )

            // Verify that the outer cell was probed once during the activation (in order to observe the inner cell)
            assertEquals(
                expected = 1,
                actual = outerCell.getAndResetProbingCount(),
            )

            // Verify that the inner cell wasn't probed during the activation
            assertEquals(
                expected = 0,
                actual = innerCell.getAndResetProbingCount(),
            )
        }

        // Test both the case when the outer cell is updated before activation and when it isn't.

        testCase(shouldUpdateOuterCell = false)

        testCase(shouldUpdateOuterCell = true)
    }

    /**
     * When the tested cell vertex is deactivated, it should remove the observers from its (current) dependencies.
     * Deactivation should happen when the last observer is removed.
     */
    @Test
    fun testSwitch_deactivation() {
        fun testCase(
            shouldUpdateOuterCell: Boolean,
        ) {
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

            // Add the first downstream observer
            val cellVerifier1 = assertNotNull(
                actual = switchCell.verifyActivated(),
            )

            // Add another downstream observer
            val cellVerifier2 = assertNotNull(
                actual = switchCell.verifyActivated(),
            )

            val innerCell = when {
                shouldUpdateOuterCell -> {
                    outerCell.setExternally(
                        newValue = innerCell2,
                    )

                    innerCell2
                }

                else -> innerCell1
            }

            // Reset the probing counts to ignore any probing performed during activation
            outerCell.getAndResetProbingCount()
            innerCell.getAndResetProbingCount()

            // Remove the first observer
            cellVerifier1.deactivate()

            // Verify that removing a single observer doesn't deactivate the cell
            // (the upstream observers are still present)

            assertEquals(
                expected = 1,
                actual = outerCell.observerCount,
            )

            assertEquals(
                expected = 1,
                actual = innerCell.observerCount,
            )

            // Remove the second observer (the last one)
            cellVerifier2.deactivate()

            // Verify that removing the last observer deactivates the cell
            // (the upstream observers are removed)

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

            // Verify that no probing is performed during the deactivation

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
        }

        // Test both the case when the outer cell is updated before deactivation and when it isn't.

        testCase(shouldUpdateOuterCell = false)

        testCase(shouldUpdateOuterCell = true)
    }

    /**
     * When the tested cell is sampled, the dependencies should be probed minimally in order to avoid unnecessary
     * computational overhead.
     *
     * Activation shouldn't affect this behavior. In the current implementation, activation doesn't involve value
     * caching.
     *
     * Consecutive probing shouldn't affect this behavior. There should be no attempt to cache or store
     * the value in any way, temporarily or long-term.
     */
    @Test
    fun testSwitch_sample_computation() {
        fun testCase(
            shouldActivate: Boolean,
        ) {
            val innerCell = FakeSourceCell(
                initialValue = 10,
            )

            val outerCell = FakeSourceCell(
                initialValue = innerCell,
            )

            val switchCell = Cell.switch(outerCell)

            if (shouldActivate) {
                switchCell.verifyActivated()

                outerCell.getAndResetProbingCount()
            }

            fun testSampling() {
                switchCell.sampleExternally()

                assertEquals(
                    expected = when {
                        // If the cell is active, it maintains a fresh inner cell reference, so it doesn't need to probe
                        // the outer cell. Probing minimally means not probing at all in this case.
                        shouldActivate -> 0

                        // If the cell is inactive, it needs to probe the outer cell to learn the current inner cell.
                        else -> 1
                    },
                    actual = outerCell.getAndResetProbingCount(),
                )

                assertEquals(
                    expected = 1,
                    actual = innerCell.getAndResetProbingCount(),
                )
            }

            // Sample the cell multiple times to verify that no caching is attempted

            testSampling()

            testSampling()

            testSampling()
        }

        testCase(shouldActivate = false)

        testCase(shouldActivate = true)
    }

    /**
     * When the tested cell is sampled, the sampled value should correctly reflect the current value of the current
     * inner cell.
     *
     * The activation shouldn't affect this behavior.
     */
    @Test
    fun testSwitch_sampled_value_initial() {
        fun testCase(
            shouldActivate: Boolean,
        ) {
            val innerCell = FakeSourceCell(
                initialValue = 10,
            )

            val outerCell = FakeSourceCell(
                initialValue = innerCell,
            )

            val switchCell = Cell.switch(outerCell)

            if (shouldActivate) {
                switchCell.verifyActivated()
            }

            assertEquals(
                expected = 10,
                actual = switchCell.sampleExternally(),
            )
        }

        testCase(shouldActivate = false)

        testCase(shouldActivate = true)
    }

    /**
     * When the tested cell is sampled, the sampled value should correctly reflect the current value of the current
     * inner cell (even when the inner cell was updated).
     *
     * The activation shouldn't affect this behavior.
     */
    @Test
    fun testSwitch_sampled_value_innerCellUpdated() {
        fun testCase(
            shouldActivate: Boolean,
        ) {
            val innerCell = FakeSourceCell(
                initialValue = 10,
            )

            val outerCell = FakeSourceCell(
                initialValue = innerCell,
            )

            val switchCell = Cell.switch(outerCell)

            if (shouldActivate) {
                switchCell.verifyActivated()
            } else {
                // Sample the initial value. This gives the tested cell a potential to incorrectly store/cache something.
                switchCell.sampleExternally()
            }

            innerCell.setExternally(11)

            // Verify that the new inner cell's value is correctly picked up
            assertEquals(
                expected = 11,
                actual = switchCell.sampleExternally(),
            )
        }

        testCase(shouldActivate = false)

        testCase(shouldActivate = true)
    }

    /**
     * When the tested cell is sampled, the sampled value should correctly reflect the current value of the current
     * inner cell (even when the outer cell was updated).
     *
     * The activation shouldn't affect this behavior.
     */
    @Test
    fun testSwitch_sampled_value_outerCellUpdated() {
        fun testCase(
            shouldActivate: Boolean,
        ) {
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

            if (shouldActivate) {
                switchCell.verifyActivated()
            }

            // Sample the initial value. This gives the tested cell a potential to incorrectly store/cache the computed value.
            switchCell.sampleExternally()

            outerCell.setExternally(innerCell2)

            // Verify that the new inner cell is correctly picked up
            assertEquals(
                expected = 20,
                actual = switchCell.sampleExternally(),
            )
        }

        testCase(shouldActivate = false)

        testCase(shouldActivate = true)
    }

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

package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

// TODO: Succession, diamond propagation
class CellSwitchTests {
    /**
     * Merely creating a `switch` cell object shouldn't immediately affect its dependencies.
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
     * Activation should happen when the last observer is removed.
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
            innerCell1.getAndResetProbingCount()
            innerCell2.getAndResetProbingCount()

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
                // Sample the inactive cell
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
     * When the tested cell is sampled consecutively, the dependencies should be probed _exactly_ once. They shouldn't
     * be probed more to avoid unnecessary computational overhead. They shouldn't be probed less (which would suggest
     * a caching attempt of some sort) to avoid unnecessary memory overhead.
     *
     * Activation shouldn't affect this behavior in a significant manner.
     */
    @Test
    fun testSwitch_sample_computation_consecutive() {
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

            // Sample the inactive cell once
            switchCell.sampleExternally()

            // Reset the probing counts to ignore any probing performed during the first sampling
            outerCell.getAndResetProbingCount()
            innerCell.getAndResetProbingCount()

            // Sample the inactive cell again

            switchCell.sampleExternally()

            assertEquals(
                expected = when {
                    // If the cell is active, it maintains a fresh inner cell reference, so it doesn't need to probe
                    // the outer cell. Otherwise, activation shouldn't involve any caching.
                    shouldActivate -> 0

                    else -> 1
                },
                actual = outerCell.getAndResetProbingCount(),
            )

            // Verify that the inner cell was probed exactly once
            assertEquals(
                expected = 1,
                actual = innerCell.getAndResetProbingCount(),
            )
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
            }

            // Sample the initial value. This gives the tested cell a potential to incorrectly store/cache something.
            switchCell.sampleExternally()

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

        // Update the inner cell
        innerCell.setExternally(
            newValue = 11,
        )

        // Verify that the new value was propagated to the observers

        assertEquals(
            expected = listOf(11),
            actual = cellVerifier.removeReceivedNewValues(),
        )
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

        val outerCell = FakeSourceCell(
            initialValue = innerCell1,
        )

        val switchCell = Cell.switch(outerCell)

        val cellVerifier = assertNotNull(
            actual = switchCell.verifyActivated(),
        )

        // Update the inner cell
        outerCell.setExternally(
            newValue = innerCell2,
        )

        // Verify that the current value of the new inner cell was propagated to the observers

        assertEquals(
            expected = listOf(20),
            actual = cellVerifier.removeReceivedNewValues(),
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

        // Ignore the propagation of the new inner cell's current value
        cellVerifier.removeReceivedNewValues()

        // Update the new inner cell
        innerCell2.setExternally(
            newValue = 21,
        )

        // Verify that the new value of the new inner cell was propagated to the observers
        assertEquals(
            expected = listOf(21),
            actual = cellVerifier.removeReceivedNewValues(),
        )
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

        // Ignore the propagation of the new inner cell's current value
        cellVerifier.removeReceivedNewValues()

        // Update the old inner cell
        innerCell1.setExternally(
            newValue = 11,
        )

        // Verify that no value was propagated to the observers
        assertEquals(
            expected = listOf(),
            actual = cellVerifier.removeReceivedNewValues(),
        )
    }
}

package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v4.event_stream.test_utils.verifyActivated
import kotlin.test.Ignore
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * When the outer cell updates to a new inner cell at some moment, that inner
 * cell's newest value should be propagated to the tested cell downstream observers.
 *
 * The inner cell's "newest" value is either:
 * - its old value in the case when the inner cell doesn't change at the given moment
 * - its new value in the case when the inner cell does change at the given moment
 *
 * If the current inner cell updates to a new value (and the outer cell doesn't
 * update at the same time), that new value should be propagated to the tested
 * cell downstream observers.
 */
class CellSwitchPropagationTests {
    private interface PropagationPreparator {
        fun prepareSteps(
            outerCell: FakeSourceCell<FakeSourceCell<Int>>,
            innerCell1: FakeSourceCell<Int>,
            innerCell2: FakeSourceCell<Int>,
            innerCell3: FakeSourceCell<Int>,
        ): List<PropagationStep>
    }

    private data class PropagationStep(
        val newInnerCell: FakeSourceCell<Int>? = null,
        val newInnerValue1: Int? = null,
        val newInnerValue2: Int? = null,
        val newInnerValue3: Int? = null,
        val expectedNewValue: Int?,
    ) {
        fun buildUpdates(
            outerCell: FakeSourceCell<FakeSourceCell<Int>>,
            innerCell1: FakeSourceCell<Int>,
            innerCell2: FakeSourceCell<Int>,
            innerCell3: FakeSourceCell<Int>,
        ): List<FakeSourceCell.FakeExternalUpdate<*>> = listOfNotNull(
            this.newInnerCell?.let { newInnerCell ->
                FakeSourceCell.FakeExternalUpdate(
                    sourceCell = outerCell,
                    newValue = newInnerCell,
                )
            },
            this.newInnerValue1?.let { newInnerValue1 ->
                FakeSourceCell.FakeExternalUpdate(
                    sourceCell = innerCell1,
                    newValue = newInnerValue1,
                )
            },
            this.newInnerValue2?.let { newInnerValue2 ->
                FakeSourceCell.FakeExternalUpdate(
                    sourceCell = innerCell2,
                    newValue = newInnerValue2,
                )
            },
            this.newInnerValue3?.let { newInnerValue3 ->
                FakeSourceCell.FakeExternalUpdate(
                    sourceCell = innerCell3,
                    newValue = newInnerValue3,
                )
            },
        )
    }

    private fun testPropagationScenario(
        initialInnerValue1: Int = 10,
        initialInnerValue2: Int = 20,
        initialInnerValue3: Int = 30,
        preparator: PropagationPreparator,
    ) = with(PureContext.External) {
        val innerCell1 = FakeSourceCell(
            initialValue = initialInnerValue1,
        )

        val innerCell2 = FakeSourceCell(
            initialValue = initialInnerValue2,
        )

        val innerCell3 = FakeSourceCell(
            initialValue = initialInnerValue3,
        )

        val outerCell = FakeSourceCell(
            initialValue = innerCell1,
        )

        val switchCell = Cell.switch(outerCell)

        val cellVerifier = assertNotNull(
            actual = switchCell.verifyActivated(),
        )

        val steps = preparator.prepareSteps(
            outerCell = outerCell,
            innerCell1 = innerCell1,
            innerCell2 = innerCell2,
            innerCell3 = innerCell3,
        )

        steps.forEach { step ->
            FakeSourceCell.setMultipleExternally(
                updates = step.buildUpdates(
                    outerCell = outerCell,
                    innerCell1 = innerCell1,
                    innerCell2 = innerCell2,
                    innerCell3 = innerCell3,
                ),
            )

            assertEquals(
                expected = listOfNotNull(
                    step.expectedNewValue,
                ),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }
    }

    /**
     * A scenario where only the (initial) inner cell updates its value.
     */
    @Test
    fun testSwitch_propagation_innerCellUpdate() = testPropagationScenario(
        initialInnerValue1 = 11,
        preparator = object : PropagationPreparator {
            override fun prepareSteps(
                outerCell: FakeSourceCell<FakeSourceCell<Int>>,
                innerCell1: FakeSourceCell<Int>,
                innerCell2: FakeSourceCell<Int>,
                innerCell3: FakeSourceCell<Int>,
            ): List<PropagationStep> = listOf(
                // Update the inner cell's value
                PropagationStep(
                    newInnerValue1 = 12,
                    expectedNewValue = 12,
                ),
                // Update the inner cell's value (again)
                PropagationStep(
                    newInnerValue1 = 13,
                    expectedNewValue = 13,
                ),
            )
        },
    )

    /**
     * A scenario where the outer cell updates to a new inner cell, and then
     * that inner cell updates its value.
     */
    @Test
    fun testSwitch_propagation_outerCellUpdate() = testPropagationScenario(
        initialInnerValue1 = 11,
        initialInnerValue2 = 21,
        initialInnerValue3 = 31,
        preparator = object : PropagationPreparator {
            override fun prepareSteps(
                outerCell: FakeSourceCell<FakeSourceCell<Int>>,
                innerCell1: FakeSourceCell<Int>,
                innerCell2: FakeSourceCell<Int>,
                innerCell3: FakeSourceCell<Int>,
            ): List<PropagationStep> = listOf(
                // Update the outer cell
                PropagationStep(
                    newInnerCell = innerCell2,
                    expectedNewValue = 21,
                ),
                // Update the new inner cell's value
                PropagationStep(
                    newInnerValue2 = 22,
                    expectedNewValue = 22,
                ),
                // Update the outer cell (again)
                PropagationStep(
                    newInnerCell = innerCell3,
                    expectedNewValue = 31,
                ),
                // Update the newest inner cell's value
                PropagationStep(
                    newInnerValue3 = 32,
                    expectedNewValue = 32,
                ),
            )
        },
    )

    /**
     * A scenario where the outer cell updates to a new inner cell, and then
     * the old inner cell updates its value (which should NOT be propagated).
     */
    @Test
    fun testSwitch_propagation_oldInnerCellUpdate() = testPropagationScenario(
        initialInnerValue1 = 11,
        initialInnerValue2 = 21,
        initialInnerValue3 = 31,
        preparator = object : PropagationPreparator {
            override fun prepareSteps(
                outerCell: FakeSourceCell<FakeSourceCell<Int>>,
                innerCell1: FakeSourceCell<Int>,
                innerCell2: FakeSourceCell<Int>,
                innerCell3: FakeSourceCell<Int>,
            ): List<PropagationStep> = listOf(
                // Update the outer cell
                PropagationStep(
                    newInnerCell = innerCell2,
                    expectedNewValue = 21,
                ),
                // Update the _old_ inner cell's value
                PropagationStep(
                    newInnerValue1 = 22,
                    // Verify that it's not propagated
                    expectedNewValue = null,
                ),
            )
        },
    )

    /**
     * A scenario where the outer cell updates to a new inner cell, and that
     * inner cell also updates its value at the same time.
     */
    @Test
    @Ignore // TODO: Diamond updates are not implemented correctly!
    fun testSwitch_propagation_diamondUpdate() = testPropagationScenario(
        initialInnerValue1 = 11,
        initialInnerValue2 = 21,
        preparator = object : PropagationPreparator {
            override fun prepareSteps(
                outerCell: FakeSourceCell<FakeSourceCell<Int>>,
                innerCell1: FakeSourceCell<Int>,
                innerCell2: FakeSourceCell<Int>,
                innerCell3: FakeSourceCell<Int>,
            ): List<PropagationStep> = listOf(
                // Update the outer cell _and_ the new inner cell at the same time
                PropagationStep(
                    newInnerCell = innerCell2,
                    newInnerValue2 = 22,
                    expectedNewValue = 22,
                ),
            )
        },
    )
}

package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.test_utils.TransformationVerifier2
import dev.toolkt.reactive_v4.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v4.event_stream.test_utils.verifyActivated
import kotlin.test.Ignore
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class CellMap2PropagationTests {
    private interface PropagationPreparator {
        fun prepareSteps(
            sourceCell1: FakeSourceCell<Int>,
            sourceCell2: FakeSourceCell<Char>,
        ): List<PropagationStep>
    }

    private data class PropagationStep(
        val newSourceValue1: Int? = null,
        val newSourceValue2: Char? = null,
        val expectedNewValue: String,
    ) {
        fun buildUpdates(
            sourceCell1: FakeSourceCell<Int>,
            sourceCell2: FakeSourceCell<Char>,
        ): List<FakeSourceCell.FakeExternalUpdate<*>> = listOfNotNull(
            this.newSourceValue1?.let { newSourceValue1 ->
                FakeSourceCell.FakeExternalUpdate(
                    sourceCell = sourceCell1,
                    newValue = newSourceValue1,
                )
            },
            this.newSourceValue2?.let { newSourceValue2 ->
                FakeSourceCell.FakeExternalUpdate(
                    sourceCell = sourceCell2,
                    newValue = newSourceValue2,
                )
            },
        )
    }

    private fun testPropagationScenario(
        initialSourceValue1: Int,
        initialSourceValue2: Char,
        preparator: PropagationPreparator,
    ) = with(PureContext.External) {
        val sourceCell1 = FakeSourceCell(
            initialValue = initialSourceValue1,
        )

        val sourceCell2 = FakeSourceCell(
            initialValue = initialSourceValue2,
        )

        val transformationVerifier = TransformationVerifier2 { a: Int, b: Char ->
            "$a:$b"
        }

        val map2Cell = Cell.map2(
            cell1 = sourceCell1,
            cell2 = sourceCell2,
            transform = transformationVerifier::transform,
        )

        val cellVerifier = assertNotNull(
            actual = map2Cell.verifyActivated(),
        )

        val steps = preparator.prepareSteps(
            sourceCell1 = sourceCell1,
            sourceCell2 = sourceCell2,
        )

        steps.forEach { step ->
            FakeSourceCell.setMultipleExternally(
                updates = step.buildUpdates(
                    sourceCell1 = sourceCell1,
                    sourceCell2 = sourceCell2,
                ),
            )

            assertEquals(
                expected = listOf(
                    step.expectedNewValue,
                ),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }
    }

    /**
     * A scenario where the source cells updates in turns.
     */
    @Test
    fun testMap2_propagation_sourceCellUpdates() = testPropagationScenario(
        initialSourceValue1 = 11,
        initialSourceValue2 = 'A',
        preparator = object : PropagationPreparator {
            override fun prepareSteps(
                sourceCell1: FakeSourceCell<Int>,
                sourceCell2: FakeSourceCell<Char>,
            ): List<PropagationStep> = listOf(
                // Update the first source cell's value
                PropagationStep(
                    newSourceValue1 = 12,
                    expectedNewValue = "12:A",
                ),
                // Update the second source cell's value
                PropagationStep(
                    newSourceValue2 = 'B',
                    expectedNewValue = "12:B",
                ),
                // Update the first source cell's value (again)
                PropagationStep(
                    newSourceValue1 = 13,
                    expectedNewValue = "13:B",
                ),
            )
        },
    )

    /**
     * A scenario where the source cells update at the same time.
     */
    @Test
    @Ignore // TODO: Diamond updates are not implemented correctly!
    fun testMap2_propagation_diamondUpdate() = testPropagationScenario(
        initialSourceValue1 = 12,
        initialSourceValue2 = 'B',
        preparator = object : PropagationPreparator {
            override fun prepareSteps(
                sourceCell1: FakeSourceCell<Int>,
                sourceCell2: FakeSourceCell<Char>,
            ): List<PropagationStep> = listOf(
                // Update both source cells' values at the same time
                PropagationStep(
                    newSourceValue1 = 13,
                    newSourceValue2 = 'B',
                    expectedNewValue = "13:B",
                ),
            )
        },
    )
}

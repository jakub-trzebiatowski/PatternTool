package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.TransformationVerifier2
import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v3.event_stream.test_utils.MutableCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class CellMap2Tests {
    /**
     * Merely creating a tested cell shouldn't immediately affect its dependencies.
     */
    @Test
    fun testMap2_creation() {
        val sourceCell1 = MutableCell.createExternally(
            initialValue = 1,
        )

        val sourceCell2 = MutableCell.createExternally(
            initialValue = 'X',
        )

        val transformationVerifier = TransformationVerifier2 { a: Int, b: Char ->
            "$a:$b"
        }

        Cell.map2(
            cell1 = sourceCell1,
            cell2 = sourceCell2,
            transform = transformationVerifier::transform,
        )

        assertEquals(
            expected = 0,
            actual = sourceCell1.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = sourceCell2.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )
    }

    /**
     * When the tested cell vertex is activated, it should add observers to the source cell.
     * Activation should happen when the first observer is added.
     */
    @Test
    fun testMap2_activation() {
        val sourceCell1 = MutableCell.createExternally(
            initialValue = 2,
        )

        val sourceCell2 = MutableCell.createExternally(
            initialValue = 'Y',
        )

        val transformationVerifier = TransformationVerifier2 { a: Int, b: Char ->
            "$a:$b"
        }

        val map2Cell = Cell.map2(
            cell1 = sourceCell1,
            cell2 = sourceCell2,
            transform = transformationVerifier::transform,
        )

        assertNotNull(
            actual = map2Cell.verifyActivated(),
        )

        assertEquals(
            expected = 1,
            actual = sourceCell1.observerCount,
        )

        assertEquals(
            expected = 1,
            actual = sourceCell2.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )
    }

    /**
     * When the tested cell vertex is deactivated, it should remove the observers from the source cells.
     * Deactivation should happen when the last observer is removed.
     */
    @Test
    fun testMap2_deactivation() {
        val sourceCell1 = MutableCell.createExternally(
            initialValue = 2,
        )

        val sourceCell2 = MutableCell.createExternally(
            initialValue = 'Y',
        )

        val transformationVerifier = TransformationVerifier2 { a: Int, b: Char ->
            "$a:$b"
        }

        val map2Cell = Cell.map2(
            cell1 = sourceCell1,
            cell2 = sourceCell2,
            transform = transformationVerifier::transform,
        )

        // Add the first downstream observer
        val cellVerifier1 = assertNotNull(
            actual = map2Cell.verifyActivated(),
        )

        // Add another downstream observer
        val cellVerifier2 = assertNotNull(
            actual = map2Cell.verifyActivated(),
        )

        // Remove the first observer
        cellVerifier1.deactivate()

        // Verify that removing a single observer doesn't deactivate the tested cell

        assertEquals(
            expected = 1,
            actual = sourceCell1.observerCount,
        )

        assertEquals(
            expected = 1,
            actual = sourceCell2.observerCount,
        )

        // Remove the second observer (the last one)
        cellVerifier2.deactivate()

        // Verify that removing the last observer deactivates the tested cell

        assertEquals(
            expected = 0,
            actual = sourceCell1.observerCount,
        )

        assertEquals(
            expected = 0,
            actual = sourceCell2.observerCount,
        )

        // Verify that the source cells were not probed once during the deactivation

        assertEquals(
            expected = 0,
            actual = sourceCell1.getAndResetProbingCount(),
        )

        assertEquals(
            expected = 0,
            actual = sourceCell2.getAndResetProbingCount(),
        )

        // Verify that the transformation function wasn't called during the deactivation
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )
    }

    /**
     * When the tested cell is sampled, it should produce the value being a transformation of the current source cell values.
     * The source cells should be probed minimally, and the transformation function should be called minimally.
     *
     * Activation shouldn't affect this behavior. In the current implementation, activation doesn't involve value caching.
     *
     * Consecutive sampling shouldn't affect this behavior. There should be no attempt to cache or store the value in
     * any way, temporarily or long-term.
     */
    @Test
    fun testMap2_sampling() {
        fun testCase(
            shouldActivate: Boolean,
        ) {
            fun testSetup(
                initialSourceValue1: Int,
                newSourceValue1: Int?,
                initialSourceValue2: Char,
                newSourceValue2: Char?,
                expectedSampledValue: String,
            ) {
                val sourceCell1 = MutableCell.createExternally(
                    initialValue = initialSourceValue1,
                )

                val sourceCell2 = MutableCell.createExternally(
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

                if (shouldActivate) {
                    map2Cell.verifyActivated()
                } else {
                    // Sample the initial value. This gives the tested cell a potential to incorrectly store/cache something.
                    map2Cell.sampleExternally()
                }

                if (newSourceValue1 != null) {
                    sourceCell1.setExternally(
                        newValue = newSourceValue1,
                    )
                }

                if (newSourceValue2 != null) {
                    sourceCell2.setExternally(
                        newValue = newSourceValue2,
                    )
                }

                sourceCell1.getAndResetProbingCount()
                sourceCell2.getAndResetProbingCount()
                transformationVerifier.getAndResetTransformationCount()

                fun testSampling() {
                    // Sample the tested cell with the given setup
                    assertEquals(
                        expected = expectedSampledValue,
                        actual = map2Cell.sampleExternally(),
                    )

                    // Verify that each source cell was probed exactly once

                    assertEquals(
                        expected = 1,
                        actual = sourceCell1.getAndResetProbingCount(),
                    )

                    assertEquals(
                        expected = 1,
                        actual = sourceCell2.getAndResetProbingCount(),
                    )

                    // Verify that the transformation function was called exactly once
                    assertEquals(
                        expected = 1,
                        actual = transformationVerifier.getAndResetTransformationCount(),
                    )
                }

                // Sample the cell multiple times to verify that no caching is attempted

                testSampling()

                testSampling()

                testSampling()
            }

            testSetup(
                initialSourceValue1 = 10,
                newSourceValue1 = null,
                initialSourceValue2 = 'A',
                newSourceValue2 = null,
                expectedSampledValue = "10:A",
            )

            testSetup(
                initialSourceValue1 = 10,
                newSourceValue1 = 11,
                initialSourceValue2 = 'A',
                newSourceValue2 = null,
                expectedSampledValue = "11:A",
            )

            testSetup(
                initialSourceValue1 = 10,
                newSourceValue1 = null,
                initialSourceValue2 = 'A',
                newSourceValue2 = 'B',
                expectedSampledValue = "10:B",
            )

            testSetup(
                initialSourceValue1 = 10,
                newSourceValue1 = 11,
                initialSourceValue2 = 'A',
                newSourceValue2 = 'B',
                expectedSampledValue = "11:B",
            )
        }

        testCase(shouldActivate = false)

        testCase(shouldActivate = true)
    }

    /**
     * When one of the source cells updates, the new transformed value should be propagated to the downstream observers.
     */
    @Test
    fun testMap2_propagation() {
        val sourceCell1 = MutableCell.createExternally(
            initialValue = 5,
        )

        val sourceCell2 = MutableCell.createExternally(
            initialValue = 'V',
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

        fun <SourceValueT> testPropagation(
            updatedSourceCell: FakeSourceCell<SourceValueT>,
            newSourceValue: SourceValueT,
            expectedProbeCount1: Int,
            expectedProbeCount2: Int,
            expectedNewValue: String,
        ) {
            updatedSourceCell.setExternally(
                newValue = newSourceValue,
            )

            assertEquals(
                expected = expectedProbeCount1,
                actual = sourceCell1.getAndResetProbingCount(),
            )

            assertEquals(
                expected = expectedProbeCount2,
                actual = sourceCell2.getAndResetProbingCount(),
            )

            // Verify that the transformation function was called exactly once
            assertEquals(
                expected = 1,
                actual = transformationVerifier.getAndResetTransformationCount(),
            )

            assertEquals(
                expected = listOf(expectedNewValue),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }

        testPropagation(
            updatedSourceCell = sourceCell1,
            newSourceValue = 6,
            // Verify that the first source cell (that was just updated) wasn't probed
            expectedProbeCount1 = 0,
            // Verify that the second cell (that wasn't updated) was probed exactly once
            expectedProbeCount2 = 1,
            expectedNewValue = "6:V",
        )

        testPropagation(
            updatedSourceCell = sourceCell2,
            newSourceValue = 'U',
            // Verify that the first source cell (that wasn't updated) was probed exactly once
            expectedProbeCount1 = 1,
            // Verify that the second cell (that was just updated) wasn't probed
            expectedProbeCount2 = 0,
            expectedNewValue = "6:U",
        )

        testPropagation(
            updatedSourceCell = sourceCell1,
            newSourceValue = 7,
            // Verify that the first source cell (that was just updated) wasn't probed
            expectedProbeCount1 = 0,
            // Verify that the second cell (that wasn't updated) was probed exactly once
            expectedProbeCount2 = 1,
            expectedNewValue = "7:U",
        )

        testPropagation(
            updatedSourceCell = sourceCell2,
            newSourceValue = 'T',
            // Verify that the first source cell (that wasn't updated) was probed exactly once
            expectedProbeCount1 = 1,
            // Verify that the second cell (that was just updated) wasn't probed
            expectedProbeCount2 = 0,
            expectedNewValue = "7:T",
        )
    }
}

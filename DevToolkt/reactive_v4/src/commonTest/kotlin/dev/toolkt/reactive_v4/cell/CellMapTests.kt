package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.test_utils.TransformationVerifier
import dev.toolkt.reactive_v4.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v4.event_stream.test_utils.MutableCell
import dev.toolkt.reactive_v4.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * TODO:
 * - New values test (it should not add observers to the source map/hold cell)
 * - Source succession test
 */
class CellMapTests {
    /**
     * Merely creating a tested cell object shouldn't immediately affect its dependencies.
     */
    @Test
    fun testMap_creation() = with(PureContext.External) {
        val sourceCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformationVerifier = TransformationVerifier { it: Int ->
            "$it"
        }

        sourceCell.map(transformationVerifier::transform)

        // Verify that the source cell isn't probed up front
        assertEquals(
            expected = 0,
            actual = sourceCell.getAndResetProbingCount(),
        )

        // Verify that the transformation function isn't called up front
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that no upstream observers are added up front
        assertEquals(
            expected = 0,
            actual = sourceCell.observerCount,
        )
    }

    /**
     * When the tested cell vertex is activated, it should add an observer to the source cell.
     * Activation should happen when the first observer is added.
     */
    @Test
    fun testMap_activation() = with(PureContext.External) {
        val sourceCell = FakeSourceCell(
            initialValue = 10,
        )

        val transformationVerifier = TransformationVerifier { it: Int ->
            "$it"
        }

        val mapCell = sourceCell.map(transformationVerifier::transform)

        // Add the first downstream observer
        assertNotNull(
            actual = mapCell.verifyActivated(),
        )

        // Verify that the upstream observers are added when the first downstream observer is added

        assertEquals(
            expected = 1,
            actual = sourceCell.observerCount,
        )

        // Add another downstream observer
        assertNotNull(
            actual = mapCell.verifyActivated(),
        )

        // Verify that no extra upstream observers are added when another downstream observer is added

        assertEquals(
            expected = 1,
            actual = sourceCell.observerCount,
        )

        // Verify that the source cell was not probed once during the activation
        assertEquals(
            expected = 0,
            actual = sourceCell.getAndResetProbingCount(),
        )

        // Verify that the transformation function wasn't called during the activation
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )
    }

    /**
     * When the tested cell vertex is deactivated, it should remove the observer from the source cell.
     * Deactivation should happen when the last observer is removed.
     */
    @Test
    fun testMap_deactivation() = with(PureContext.External) {
        val sourceCell = FakeSourceCell(
            initialValue = 10,
        )

        val transformationVerifier = TransformationVerifier { it: Int ->
            "$it"
        }

        val mapCell = sourceCell.map(transformationVerifier::transform)

        // Add the first downstream observer
        val cellVerifier1 = assertNotNull(
            actual = mapCell.verifyActivated(),
        )

        // Add another downstream observer
        val cellVerifier2 = assertNotNull(
            actual = mapCell.verifyActivated(),
        )

        // Remove the first observer
        cellVerifier1.deactivate()

        // Verify that removing a single observer doesn't deactivate the tested cell
        assertEquals(
            expected = 1,
            actual = sourceCell.observerCount,
        )

        // Remove the second observer (the last one)
        cellVerifier2.deactivate()

        // Verify that removing the last observer deactivates the tested cell
        assertEquals(
            expected = 0,
            actual = sourceCell.observerCount,
        )

        // Verify that the source cell was not probed once during the deactivation
        assertEquals(
            expected = 0,
            actual = sourceCell.getAndResetProbingCount(),
        )

        // Verify that the transformation function wasn't called during the deactivation
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )
    }

    /**
     * When the tested cell is sampled, it should produce the value being a transformation of the current source cell value.
     * The source cell should be probed minimally, and the transformation function should be called minimally.
     *
     * Activation shouldn't affect this behavior. In the current implementation, activation doesn't involve value caching.
     *
     * Consecutive sampling shouldn't affect this behavior. There should be no attempt to cache or store the value in
     * any way, temporarily or long-term.
     */
    @Test
    fun testMap_sampling() = with(PureContext.External) {
        fun testCase(
            shouldActivate: Boolean,
        ) {
            fun testSetup(
                initialSourceValue: Int,
                newSourceValue: Int?,
                expectedSampledValue: String,
            ) {
                val sourceCell = FakeSourceCell(
                    initialValue = initialSourceValue,
                )

                val transformationVerifier = TransformationVerifier { it: Int ->
                    "$it"
                }

                val mapCell = sourceCell.map(transformationVerifier::transform)

                if (shouldActivate) {
                    mapCell.verifyActivated()
                } else {
                    // Sample the initial value. This gives the tested cell a potential to incorrectly store/cache something.
                    mapCell.sampleExternally()

                    sourceCell.getAndResetProbingCount()
                }

                if (newSourceValue != null) {
                    sourceCell.setExternally(
                        newValue = newSourceValue,
                    )

                    sourceCell.getAndResetProbingCount()
                }

                transformationVerifier.getAndResetTransformationCount()

                fun testSampling() {
                    // Sample the tested cell with the given setup
                    assertEquals(
                        expected = expectedSampledValue,
                        actual = mapCell.sampleExternally(),
                    )

                    assertEquals(
                        expected = 1,
                        actual = sourceCell.getAndResetProbingCount(),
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
                initialSourceValue = 10,
                newSourceValue = null,
                expectedSampledValue = "10",
            )

            testSetup(
                initialSourceValue = 10,
                newSourceValue = 11,
                expectedSampledValue = "11",
            )
        }

        testCase(shouldActivate = false)

        testCase(shouldActivate = true)
    }

    /**
     * When the tested cell is sampled at the same moment when the source cell updates, the sampled value should be a
     * transformation of the old source value.
     */
    @Test
    fun testMap_atomicity() = with(PureContext.External) {
        val sourceCell = FakeSourceCell(
            initialValue = 10,
        )

        val mapCell = sourceCell.map { it.toString() }

        mapCell.verifyActivated()

        val sampledValue = sourceCell.setExternally(
            newValue = 20,
        ) {
            mapCell.sample()
        }

        assertEquals(
            expected = "10",
            actual = sampledValue,
        )

        assertEquals(
            expected = "20",
            actual = mapCell.sampleExternally(),
        )
    }

    /**
     * When the source cell updates, the new transformed value should be propagated to the downstream observers.
     */
    @Test
    fun testMap_propagation() = with(PureContext.External) {
        val sourceCell = FakeSourceCell(
            initialValue = 10,
        )

        val transformationVerifier = TransformationVerifier { it: Int ->
            "$it"
        }

        val mapCell = sourceCell.map(transformationVerifier::transform)

        val cellVerifier = assertNotNull(
            actual = mapCell.verifyActivated(),
        )

        fun testPropagation(
            newSourceValue: Int,
            expectedNewValue: String,
        ) {
            sourceCell.setExternally(
                newValue = newSourceValue,
            )

            // Verify that the source cell wasn't probed
            assertEquals(
                expected = 0,
                actual = sourceCell.getAndResetProbingCount(),
            )

            // Verify that the transformation function was called exactly once
            assertEquals(
                expected = 1,
                actual = transformationVerifier.getAndResetTransformationCount(),
            )

            // Verify that the transformed value was propagated to the observers
            assertEquals(
                expected = listOf(expectedNewValue),
                actual = cellVerifier.removeReceivedNewValues(),
            )
        }

        testPropagation(
            newSourceValue = 11,
            expectedNewValue = "11",
        )

        testPropagation(
            newSourceValue = 12,
            expectedNewValue = "12",
        )

        testPropagation(
            newSourceValue = 13,
            expectedNewValue = "13",
        )
    }
}

package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.TransformationVerifier
import dev.toolkt.reactive_v3.event_stream.test_utils.MutableCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class CellMapTests {
    @Test
    fun testMap_basic() {
        val sourceCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformationVerifier = TransformationVerifier { it: Int ->
            "$it"
        }

        val mapCell = sourceCell.map(transformationVerifier::transform)

        val cellVerifier1 = assertNotNull(
            actual = mapCell.verify(),
        )

        // Verify that the transformation function isn't called up front
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that no upstream observers are added when there are no downstream observers
        assertEquals(
            expected = 0,
            actual = sourceCell.observerCount,
        )

        cellVerifier1.activate()

        // Verify that the transformation function isn't called just because we added an observer
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that an upstream observer is added when the first downstream observer is added
        assertEquals(
            expected = 1,
            actual = sourceCell.observerCount,
        )

        assertEquals(
            expected = "0",
            actual = mapCell.sampleExternally(),
        )

        // Verify that the transformation function wasn't called more than necessary
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "0",
            actual = mapCell.sampleExternally(),
        )

        // Verify that the transformation isn't cached
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        sourceCell.setExternally(
            newValue = 10,
        )

        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that the new value was propagated to the observer
        assertEquals(
            expected = listOf("10"),
            actual = cellVerifier1.removeReceivedNewValues(),
        )

        assertEquals(
            expected = "10",
            actual = mapCell.sampleExternally(),
        )

        // Verify that sampling the value after it was propagated still
        // results in another transformation function call
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        val cellVerifier2 = assertNotNull(
            actual = mapCell.verifyActivated(),
        )

        sourceCell.setExternally(
            newValue = 20,
        )

        // Verify that the transformation function was called only once even
        // though there are multiple observers
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that the new value was propagated to both observers

        assertEquals(
            expected = listOf("20"),
            actual = cellVerifier1.removeReceivedNewValues(),
        )

        assertEquals(
            expected = listOf("20"),
            actual = cellVerifier2.removeReceivedNewValues(),
        )
    }
}

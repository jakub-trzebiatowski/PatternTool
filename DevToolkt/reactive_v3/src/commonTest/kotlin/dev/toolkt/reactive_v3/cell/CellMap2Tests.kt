package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.TransformationVerifier2
import dev.toolkt.reactive_v3.event_stream.test_utils.MutableCell
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class CellMap2Tests {
    @Test
    fun testMap2_basic() {
        val sourceCell1 = MutableCell.createExternally(
            initialValue = 10,
        )

        val sourceCell2 = MutableCell.createExternally(
            initialValue = 'A',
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
            actual = map2Cell.verify(),
        )

        // Verify that the transformation function isn't called up front
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that no upstream observers are added when there are no downstream observers
        assertEquals(
            expected = 0,
            actual = sourceCell1.observerCount,
        )

        cellVerifier.activate()

        // Verify that the transformation function isn't called just because we added an observer
        assertEquals(
            expected = 0,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that an upstream observer is added when the first downstream observer is added
        assertEquals(
            expected = 1,
            actual = sourceCell1.observerCount,
        )

        assertEquals(
            expected = "10:A",
            actual = map2Cell.sampleExternally(),
        )

        // Verify that the transformation function wasn't called more than necessary
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "10:A",
            actual = map2Cell.sampleExternally(),
        )

        // Verify that the transformation isn't cached
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        sourceCell1.setExternally(
            newValue = 20,
        )

        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that the new value was propagated to the observer
        assertEquals(
            expected = listOf("20:A"),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        assertEquals(
            expected = "20:A",
            actual = map2Cell.sampleExternally(),
        )

        // Verify that sampling the value after it was propagated still
        // results in another transformation function call
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        sourceCell2.setExternally(
            newValue = 'B',
        )

        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )

        // Verify that the new value was propagated to the observer
        assertEquals(
            expected = listOf("20:B"),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        assertEquals(
            expected = "20:B",
            actual = map2Cell.sampleExternally(),
        )

        // Verify that sampling the value after it was propagated still
        // results in another transformation function call
        assertEquals(
            expected = 1,
            actual = transformationVerifier.getAndResetTransformationCount(),
        )
    }
}

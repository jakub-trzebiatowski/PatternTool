package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl
import dev.toolkt.reactive_v2.event_stream.test_utils.EventStreamVerifier
import dev.toolkt.reactive_v2.event_stream.test_utils.MutableCell
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class CellMapTests {
    @Test
    fun testMap_initial() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformer = Transformer()

        val mappedCell = mutableCell.asCell.map(transformer::transform)

        assertFalse(
            actual = mutableCell.hasObservers,
        )

        // Verify that the transformation wasn't performed up front
        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        // Verify the initial value
        assertEquals(
            expected = "0",
            actual = mappedCell.sampleExternally(),
        )

        // Verify that the transformation was only called once
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )
    }

    @Test
    fun testMap_unpinned_unobserved() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformer = Transformer()

        val mappedCell = mutableCell.asCell.map(transformer::transform)

        mutableCell.setExternally(1)

        // Verify that the value wasn't transformed up-front
        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "1",
            actual = mappedCell.sampleExternally(),
        )

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "1",
            actual = mappedCell.sampleExternally(),
        )

        // Verify that sampling the value doesn't cache it
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        mutableCell.setExternally(2)

        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "2",
            actual = mappedCell.sampleExternally(),
        )

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )
    }

    @Test
    fun testMap_unpinned_observed() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformer = Transformer()

        val mappedCell = mutableCell.asCell.map(transformer::transform)

        val newValuesVerifier1 = EventStreamVerifier.listenForever(
            eventStream = mappedCell.updatedValues,
        )

        val newValuesVerifier2 = EventStreamVerifier.listenForever(
            eventStream = mappedCell.updatedValues,
        )

        assertTrue(
            actual = mutableCell.hasObservers,
        )

        mutableCell.setExternally(1)

        // Verify that the transformation was called once during the new value
        // propagation
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = listOf("1"),
            actual = newValuesVerifier1.removeReceivedEvents(),
        )

        assertEquals(
            expected = listOf("1"),
            actual = newValuesVerifier2.removeReceivedEvents(),
        )

        assertEquals(
            expected = "1",
            actual = mappedCell.sampleExternally(),
        )

        // Verify that the observation itself doesn't cause value caching
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        mutableCell.setExternally(2)

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = listOf("2"),
            actual = newValuesVerifier1.removeReceivedEvents(),
        )

        assertEquals(
            expected = listOf("2"),
            actual = newValuesVerifier2.removeReceivedEvents(),
        )

        assertEquals(
            expected = "2",
            actual = mappedCell.sampleExternally(),
        )

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )
    }

    @Test
    fun testMap_pinned_unobserved() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformer = Transformer()

        val mappedCell = mutableCell.asCell.map(transformer::transform)

        Transaction.propagate { propagationContext ->
            propagationContext.enqueueRewiring { rewiringContext ->
                // FIXME
                mappedCell as ProperCell<*>

                mappedCell.impl.pin(
                    rewiringContext = rewiringContext,
                )
            }
        }

        // Verify that the pinning caused a single transformation
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "0",
            actual = mappedCell.sampleExternally(),
        )

        // Verify that the value is cached
        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertTrue(
            actual = mutableCell.hasObservers,
        )

        mutableCell.setExternally(1)

        // Verify that the value was actively updated
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "1",
            actual = mappedCell.sampleExternally(),
        )

        // Verify that the value is cached
        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        mutableCell.setExternally(2)

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "2",
            actual = mappedCell.sampleExternally(),
        )

        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )
    }

    @Test
    fun testMap_pinned_observed() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val transformer = Transformer()

        val mappedCell = mutableCell.asCell.map(transformer::transform)

        Transaction.propagate { propagationContext ->
            propagationContext.enqueueRewiring { rewiringContext ->
                // FIXME
                mappedCell as ProperCell<*>

                mappedCell.impl.pin(
                    rewiringContext = rewiringContext,
                )
            }
        }

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        val newValuesVerifier = EventStreamVerifier.listenForever(
            eventStream = mappedCell.updatedValues,
        )

        assertTrue(
            actual = mutableCell.hasObservers,
        )

        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        mutableCell.setExternally(1)

        // Verify that value caching and propagation were based on a single
        // transformation done up-front
        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = "1",
            actual = mappedCell.sampleExternally(),
        )

        // Verify that the value is cached
        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = listOf("1"),
            actual = newValuesVerifier.removeReceivedEvents(),
        )

        mutableCell.setExternally(2)

        assertEquals(
            expected = 1,
            actual = transformer.getAndResetTransformationCount(),
        )

        assertEquals(
            expected = listOf("2"),
            actual = newValuesVerifier.removeReceivedEvents(),
        )

        assertEquals(
            expected = "2",
            actual = mappedCell.sampleExternally(),
        )

        assertEquals(
            expected = 0,
            actual = transformer.getAndResetTransformationCount(),
        )
    }

    private class Transformer {
        fun transform(
            value: Int,
        ): String {
            ++_transformationCount
            return value.toString()
        }

        private var _transformationCount = 0

        fun getAndResetTransformationCount(): Int {
            val transformationCount = _transformationCount

            _transformationCount = 0

            return transformationCount
        }
    }
}

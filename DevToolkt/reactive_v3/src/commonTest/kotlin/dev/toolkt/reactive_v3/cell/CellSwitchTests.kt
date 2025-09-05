package dev.toolkt.reactive_v3.cell

import dev.toolkt.core.async_tests.AsyncTest
import dev.toolkt.core.async_tests.AsyncTestGroup
import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.test_utils.awaitCollection
import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.hold
import dev.toolkt.reactive_v3.event_stream.map
import dev.toolkt.reactive_v3.event_stream.single
import dev.toolkt.reactive_v3.event_stream.test_utils.FakeSourceEventStream
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * TODO:
 * - Outer / inner cell succession test
 */
class CellSwitchTests {
    data object MemoryUtilizationTestGroup : AsyncTestGroup() {
        override val tests: List<AsyncTest> = listOf(
            FreezingOuterCellTest,
            FreezingOuterCellStackTest,
        )

        private data object FreezingOuterCellTest : AsyncTest() {
            private data class Setup(
                val initialInnerCellWeakRef: PlatformWeakReference<Cell<Int>>,
                val outerCellWeakRef: PlatformWeakReference<Cell<Cell<Int>>>,
                val switchCell: Cell<Int>,
            )

            override suspend fun execute() {
                val tickEventStream = FakeSourceEventStream<Unit>()

                val targetInnerCell = FakeSourceCell(
                    initialValue = 20,
                )

                val setup = run {
                    val initialInnerCell = FakeSourceCell(
                        initialValue = 10,
                    )

                    val outerCell = Moments.external {
                        tickEventStream.single().map {
                            targetInnerCell
                        }.hold(
                            initialValue = initialInnerCell,
                        )
                    }

                    val switchCell = Cell.switch(outerCell)

                    Setup(
                        initialInnerCellWeakRef = PlatformWeakReference(initialInnerCell),
                        outerCellWeakRef = PlatformWeakReference(outerCell),
                        switchCell = switchCell,
                    )
                }

                val switchCell = setup.switchCell

                val cellVerifier = assertNotNull(
                    actual = switchCell.verify(),
                )

                tickEventStream.emitExternally(Unit)

                assertEquals(
                    expected = listOf(20),
                    actual = cellVerifier.removeReceivedNewValues(),
                )

                setup.initialInnerCellWeakRef.awaitCollection(
                    tag = "${FreezingOuterCellTest::class.simpleName}/initialInnerCell",
                )

                setup.outerCellWeakRef.awaitCollection(
                    tag = "${FreezingOuterCellTest::class.simpleName}/outerCell",
                )

                assertEquals(
                    expected = 0,
                    actual = tickEventStream.listenerCount,
                )

                assertEquals(
                    expected = 20,
                    actual = switchCell.sampleExternally(),
                )

                targetInnerCell.setExternally(21)

                assertEquals(
                    expected = listOf(21),
                    actual = cellVerifier.removeReceivedNewValues(),
                )

                assertEquals(
                    expected = 21,
                    actual = switchCell.sampleExternally(),
                )
            }
        }

        private data object FreezingOuterCellStackTest : AsyncTest() {
            private data class Setup(
                val initialInnerCell1WeakRef: PlatformWeakReference<Cell<Int>>,
                val intermediateSwitchCell1WeakRef: PlatformWeakReference<Cell<Int>>,
                val initialInnerCell2WeakRef: PlatformWeakReference<Cell<Int>>,
                val intermediateSwitchCell2WeakRef: PlatformWeakReference<Cell<Int>>,
                val initialInnerCell3WeakRef: PlatformWeakReference<Cell<Int>>,
                val finalSwitchCell: Cell<Int>,
            )

            private fun buildSwitchCell(
                tickEventStream: EventStream<Unit>,
                initialInnerCell: Cell<Int>,
                targetInnerCell: Cell<Int>,
            ): Cell<Int> {
                val outerCell = Moments.external {
                    tickEventStream.single().map {
                        targetInnerCell
                    }.hold(
                        initialValue = initialInnerCell,
                    )
                }

                return Cell.switch(outerCell)
            }

            override suspend fun execute() {
                val tickEventStream1 = FakeSourceEventStream<Unit>()
                val tickEventStream2 = FakeSourceEventStream<Unit>()
                val tickEventStream3 = FakeSourceEventStream<Unit>()

                val targetInnerCell = FakeSourceCell(
                    initialValue = 0,
                )

                val setup = run {
                    val initialInnerCell1 = FakeSourceCell(
                        initialValue = 10,
                    )

                    val intermediateSwitchCell1 = buildSwitchCell(
                        tickEventStream = tickEventStream1,
                        initialInnerCell = initialInnerCell1,
                        targetInnerCell = targetInnerCell,
                    )

                    val initialInnerCell2 = FakeSourceCell(
                        initialValue = 20,
                    )

                    val intermediateSwitchCel2 = buildSwitchCell(
                        tickEventStream = tickEventStream2,
                        initialInnerCell = initialInnerCell2,
                        targetInnerCell = intermediateSwitchCell1,
                    )

                    val initialInnerCell3 = FakeSourceCell(
                        initialValue = 30,
                    )

                    val finalSwitchCell = buildSwitchCell(
                        tickEventStream = tickEventStream3,
                        initialInnerCell = initialInnerCell3,
                        targetInnerCell = intermediateSwitchCel2,
                    )

                    Setup(
                        initialInnerCell1WeakRef = PlatformWeakReference(initialInnerCell1),
                        intermediateSwitchCell1WeakRef = PlatformWeakReference(intermediateSwitchCell1),
                        initialInnerCell2WeakRef = PlatformWeakReference(initialInnerCell2),
                        intermediateSwitchCell2WeakRef = PlatformWeakReference(intermediateSwitchCel2),
                        initialInnerCell3WeakRef = PlatformWeakReference(initialInnerCell3),
                        finalSwitchCell = finalSwitchCell,
                    )
                }

                val finalSwitchCell = setup.finalSwitchCell

                val cellVerifier = assertNotNull(
                    actual = finalSwitchCell.verify(),
                )

                tickEventStream3.emitExternally(Unit)

                assertEquals(
                    expected = listOf(20),
                    actual = cellVerifier.removeReceivedNewValues(),
                )

                setup.initialInnerCell3WeakRef.awaitCollection(
                    tag = "${FreezingOuterCellStackTest::class.simpleName}/initialInnerCell3",
                )

                tickEventStream2.emitExternally(Unit)

                assertEquals(
                    expected = listOf(10),
                    actual = cellVerifier.removeReceivedNewValues(),
                )

                setup.initialInnerCell2WeakRef.awaitCollection(
                    tag = "${FreezingOuterCellStackTest::class.simpleName}/initialInnerCell2",
                )

                setup.intermediateSwitchCell2WeakRef.awaitCollection(
                    tag = "${FreezingOuterCellStackTest::class.simpleName}/intermediateSwitchCell2",
                )

                tickEventStream1.emitExternally(Unit)

                assertEquals(
                    expected = listOf(0),
                    actual = cellVerifier.removeReceivedNewValues(),
                )

                setup.initialInnerCell1WeakRef.awaitCollection(
                    tag = "${FreezingOuterCellStackTest::class.simpleName}/initialInnerCell1",
                )

                setup.intermediateSwitchCell1WeakRef.awaitCollection(
                    tag = "${FreezingOuterCellStackTest::class.simpleName}/intermediateSwitchCell1",
                )
            }
        }
    }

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
     * When the tested cell is sampled at the same moment when the outer and/or inner cell updates, the sampled value
     * should be based on the old outer/inner cells.
     */
    @Test
    fun testSwitch_atomicity() {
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

        switchCell.verifyActivated()

        val sampledValue1 = innerCell1.setExternally(
            newValue = 11,
        ) {
            switchCell.sample()
        }

        assertEquals(
            expected = 10,
            actual = sampledValue1,
        )

        assertEquals(
            expected = 11,
            actual = switchCell.sampleExternally(),
        )

        val sampledValue2 = outerCell.setExternally(
            newValue = innerCell2,
        ) {
            switchCell.sample()
        }

        assertEquals(
            expected = 11,
            actual = sampledValue2,
        )

        assertEquals(
            expected = 20,
            actual = switchCell.sampleExternally(),
        )
    }
}

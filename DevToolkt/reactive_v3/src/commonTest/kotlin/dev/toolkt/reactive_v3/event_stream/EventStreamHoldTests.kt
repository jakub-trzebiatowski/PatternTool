package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.core.async_tests.AsyncTest
import dev.toolkt.core.async_tests.AsyncTestGroup
import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.test_utils.awaitCollection
import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.sample
import dev.toolkt.reactive_v3.cell.sampleExternally
import dev.toolkt.reactive_v3.event_stream.test_utils.FakeSourceEventStream
import dev.toolkt.reactive_v3.event_stream.test_utils.verify
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyActivated
import kotlinx.coroutines.delay
import kotlinx.coroutines.yield
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.milliseconds

/**
 * TODO:
 * - Source event stream termination test
 * - New values test (it should not add observers to the source map/hold cell)
 */
class EventStreamHoldTests {
    data object MemoryUtilizationTestGroup : AsyncTestGroup() {
        override val tests: List<AsyncTest> = listOf(
            NonObservedTest,
            TerminatedSourceEventStreamTest,
        )

        private data object NonObservedTest : AsyncTest() {
            override suspend fun execute() {
                val sourceEventStream = FakeSourceEventStream<Int>()

                // Create a `hold` cell that will not have any observers at all
                val (holdCellWeakRef, holdCellVertexWeakRef) = Transaction.execute {
                    sourceEventStream.hold(1)
                }.let { holdCell ->
                    Pair(
                        PlatformWeakReference(holdCell),
                        PlatformWeakReference(holdCell.vertex),
                    )
                }


                assertEquals(
                    expected = 1,
                    actual = sourceEventStream.listenerCount,
                )

                // Verify that the tested cell object is not kept alive indefinitely
                holdCellWeakRef.awaitCollection(
                    tag = "${NonObservedTest::class.simpleName}/holdCell",
                )

                assertNull(
                    actual = holdCellWeakRef.get(),
                )

                // Verify that the tested cell vertex is not kept alive indefinitely
                holdCellVertexWeakRef.awaitCollection(
                    tag = "${NonObservedTest::class.simpleName}/holdCellVertex",
                )

                assertNull(
                    actual = holdCellVertexWeakRef.get(),
                )

                delay(100.milliseconds)

                assertEquals(
                    expected = 0,
                    actual = sourceEventStream.listenerCount,
                )
            }
        }

        private data object TerminatedSourceEventStreamTest : AsyncTest() {
            override suspend fun execute() {
                val sourceEventStream = FakeSourceEventStream<Int>()

                val (intermediateEventStreamWeakRef, holdCell) = Transaction.execute {
                    val intermediateEventStream = sourceEventStream.map { it.toString() }
                    val singleEventStream = sourceEventStream.single()

                    Pair(
                        PlatformWeakReference(intermediateEventStream),
                        singleEventStream.hold(1),
                    )
                }

                // Emit the single event from the source stream
                sourceEventStream.emitExternally(10)

                // Verify that the intermediate event stream is not kept alive after the single event was emitted
                intermediateEventStreamWeakRef.awaitCollection(
                    tag = "${TerminatedSourceEventStreamTest::class.simpleName}/intermediateEventStream",
                )

                assertEquals(
                    expected = 0,
                    actual = sourceEventStream.listenerCount,
                )

                assertEquals(
                    expected = 10,
                    actual = holdCell.sampleExternally(),
                )
            }
        }
    }

    /**
     * Merely creating a tested cell affects its source event stream.
     */
    @Test
    fun testHold_construction() {
        val eventSource = FakeSourceEventStream<Int>()

        Moments.external {
            eventSource.hold(initialValue = 0)
        }

        // Verify that the upstream listener was added although there are no downstream observers
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )
    }

    /**
     * When the tested cell is sampled, it should give the currently held value.
     *
     * As we can't afford missing even one event for correctness reasons, this
     * must work even without a single downstream observer.
     */
    @Test
    fun testHold_sampling() {
        val eventSource = FakeSourceEventStream<Int>()

        val holdCell = Moments.external {
            eventSource.hold(initialValue = 10)
        }

        // Sample the initial value
        assertEquals(
            expected = 10,
            actual = holdCell.sampleExternally(),
        )

        // Emit a new source value
        eventSource.emitExternally(20)

        // Sample the new value
        assertEquals(
            expected = 20,
            actual = holdCell.sampleExternally(),
        )
    }

    /**
     * When the tested cell is sampled at the same moment when the source event stream emits, the sampled value should
     * be the previously held value.
     */
    @Test
    fun testHold_atomicity() {
        val sourceEventStream = FakeSourceEventStream<Int>()

        val holdCell = Moments.external {
            sourceEventStream.hold(initialValue = 10)
        }

        val sampledValue = sourceEventStream.emitExternally(
            event = 20,
        ) {
            holdCell.sample()
        }

        assertEquals(
            expected = 10,
            actual = sampledValue,
        )
    }

    /**
     * When the source event stream emits, that new value should be propagated to the downstream observers.
     */
    @Test
    fun testHold_propagation() {
        val sourceEventStream = FakeSourceEventStream<Int>()

        val holdCell = Moments.external {
            sourceEventStream.hold(initialValue = 10)
        }

        val cellVerifier = assertNotNull(
            actual = holdCell.verifyActivated(),
        )

        // Emit a new source value
        sourceEventStream.emitExternally(
            event = 20,
        )

        // Verify that the new value is propagated to the observer
        assertEquals(
            expected = listOf(20),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        // Emit a new source value (again)
        sourceEventStream.emitExternally(
            event = 30,
        )

        // Verify that the new value is propagated to the observer
        assertEquals(
            expected = listOf(30),
            actual = cellVerifier.removeReceivedNewValues(),
        )
    }
}

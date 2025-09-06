package dev.toolkt.reactive_v4.event_stream

import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v4.Moments
import dev.toolkt.reactive_v4.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v4.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * The tested event stream should emit the given number of events that its source
 * event stream emits after the tested event is created and shouldn't
 * produce any more events ever.
 *
 * TODO:
 * - Source event stream termination test
 */
class EventStreamTakeTests {
    /**
     * Merely creating a tested event stream affects its source event stream.
     */
    @Test
    fun testSingle_construction() = runTestDefault {
        val eventSource = EventEmitter.createExternally<Int>()

        Moments.external {
            eventSource.take(2)
        }

        // Verify that the upstream listener was added although there are no downstream listeners
        assertEquals(
            expected = 1,
            actual = eventSource.listenerCount,
        )
    }

    /**
     * Negative count should throw an exception immediately.
     */
    @Test
    fun testTake_count_negative_propagation() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        assertIs<IllegalArgumentException>(
            assertFails {
                Moments.external {
                    eventEmitter.take(-1)
                }
            },
        )
    }

    /**
     * Count of zero should result in [dev.toolkt.reactive_v4.event_stream.vertices.SilentEventStreamVertex].
     */
    @Test
    fun testTake_count_0_propagation() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(0)
        }

        assertNull(
            actual = takeStream.verifyResumed(),
        )
    }

    /**
     * Count: 1.
     * A scenario when the downstream listener is added before the single event is emitted.
     */
    @Test
    fun testTake_count_1_propagation_caught() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(1)
        }

        val changesVerifier = assertNotNull(
            actual = takeStream.verifyResumed(),
        )

        eventEmitter.emitExternally(10)

        assertEquals(
            expected = listOf(10),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(20)

        assertEquals(
            expected = emptyList(),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(30)

        assertEquals(
            expected = emptyList(),
            actual = changesVerifier.removeReceivedEvents(),
        )
    }

    /**
     * Count: 1.
     * A scenario when the downstream listener is added after the single event is emitted.
     */
    @Test
    fun testTake_count_1_propagation_missed() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(1)
        }

        eventEmitter.emitExternally(10)

        val streamVerifier = assertNotNull(
            actual = takeStream.verifyResumed(),
        )

        eventEmitter.emitExternally(20)
        eventEmitter.emitExternally(30)

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }

    /**
     * Count: 2.
     * A scenario when the downstream listener is added before all events are emitted.
     */
    @Test
    fun testTake_count_2_propagation_caughtAll() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(2)
        }

        val changesVerifier = assertNotNull(
            actual = takeStream.verifyResumed(),
        )

        eventEmitter.emitExternally(10)

        assertEquals(
            expected = listOf(10),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(20)

        assertEquals(
            expected = listOf(20),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(30)

        assertEquals(
            expected = emptyList(),
            actual = changesVerifier.removeReceivedEvents(),
        )
    }

    /**
     * Count: 2.
     * A scenario when the downstream listener is added after some events are emitted.
     */
    @Test
    fun testTake_count_2_propagation_caughtOne() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(2)
        }

        eventEmitter.emitExternally(10)

        val changesVerifier = assertNotNull(
            actual = takeStream.verifyResumed(),
        )

        eventEmitter.emitExternally(20)

        assertEquals(
            expected = listOf(20),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(30)

        assertEquals(
            expected = emptyList(),
            actual = changesVerifier.removeReceivedEvents(),
        )
    }

    /**
     * Count: 2.
     * A scenario when the downstream listener is added after all events are emitted.
     */
    @Test
    fun testTake_count_2_propagation_missedAll() = runTestDefault {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(2)
        }

        eventEmitter.emitExternally(10)
        eventEmitter.emitExternally(20)

        val streamVerifier = assertNotNull(
            actual = takeStream.verifyResumed(),
        )

        eventEmitter.emitExternally(30)
        eventEmitter.emitExternally(40)

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }
}

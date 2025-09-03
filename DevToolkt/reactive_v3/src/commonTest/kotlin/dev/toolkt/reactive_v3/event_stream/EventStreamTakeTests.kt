package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v3.Moments
import dev.toolkt.reactive_v3.event_stream.test_utils.EventEmitter
import dev.toolkt.reactive_v3.event_stream.test_utils.EventStreamVerifier
import dev.toolkt.reactive_v3.event_stream.test_utils.verifyResumed
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertIs
import kotlin.test.assertNotNull

class EventStreamTakeTests {
    @Test
    fun testTake_negative() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        assertIs<IllegalArgumentException>(
            assertFails {
                Moments.external {
                    eventEmitter.take(-1)
                }
            },
        )
    }

    @Test
    fun testTake_zero() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val takeStream = Moments.external {
            eventEmitter.take(0)
        }

        val streamVerifier = assertNotNull(
            actual = takeStream.verifyResumed(),
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = emptyList(),
            actual = streamVerifier.removeReceivedEvents(),
        )
    }

    @Test
    fun testTake_one() {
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

    @Test
    fun testTake_two() {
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

    @Test
    fun testTake_missed() = runTestDefault {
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

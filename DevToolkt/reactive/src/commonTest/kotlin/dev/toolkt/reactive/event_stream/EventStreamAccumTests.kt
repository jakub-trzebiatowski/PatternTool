package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.cell.Cell
import dev.toolkt.reactive.effect.Moments
import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Ignore
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamAccumTests {
    @Test
    @Ignore // FIXME: Make it pass (after fixing cell loops)
    fun testAccum() {
        val eventEmitter = EventEmitter.createExternally<Char>()

        val accumCell = Moments.external {
            eventEmitter.accum(
                initialValue = "abc",
                transform = { string, char ->
                    string + char
                },
            )
        }

        val changesVerifier = EventStreamVerifier.listenForever(
            eventStream = accumCell.changes,
        )

        assertEquals(
            expected = "abc",
            actual = accumCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = emptyList(),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally('0')

        assertEquals(
            expected = "abc0",
            actual = accumCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(
                Cell.Change(
                    oldValue = "abc",
                    newValue = "abc0",
                ),
            ),
            actual = changesVerifier.removeReceivedEvents(),
        )

        eventEmitter.emitExternally('1')

        assertEquals(
            expected = "abc01",
            actual = accumCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(
                Cell.Change(
                    oldValue = "abc0",
                    newValue = "abc01",
                ),
            ),
            actual = changesVerifier.removeReceivedEvents(),
        )
    }
}

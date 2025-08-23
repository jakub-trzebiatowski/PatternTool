package dev.toolkt.reactive.future

import dev.toolkt.reactive.cell.Cell
import dev.toolkt.reactive.cell.MutableCell
import dev.toolkt.reactive.cell.createExternally
import dev.toolkt.reactive.cell.setExternally
import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class FutureSwitchHoldTests {
    @Test
    fun testSwitchHold() {
        val mutableCell1 = MutableCell.createExternally(initialValue = -10)
        val mutableCell2 = MutableCell.createExternally(initialValue = 10)

        val futureCompleter = FutureCompleter.createExternally<Cell<Int>>()

        val switchHoldCell = futureCompleter.switchHold(
            initialCell = mutableCell1,
        )

        val newValuesVerifier = EventStreamVerifier.listenForever(eventStream = switchHoldCell.newValues)

        mutableCell1.setExternally(-11)
        mutableCell2.setExternally(11)

        assertEquals(
            expected = -11,
            actual = switchHoldCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(-11),
            actual = newValuesVerifier.removeReceivedEvents(),
        )

        futureCompleter.completeExternally(mutableCell2)

        assertEquals(
            expected = 11,
            actual = switchHoldCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(11),
            actual = newValuesVerifier.removeReceivedEvents(),
        )

        mutableCell1.setExternally(-12)
        mutableCell2.setExternally(12)

        assertEquals(
            expected = 12,
            actual = switchHoldCell.currentValueUnmanaged,
        )

        assertEquals(
            expected = listOf(12),
            actual = newValuesVerifier.removeReceivedEvents(),
        )
    }
}

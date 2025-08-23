package dev.toolkt.reactive.cell

import dev.toolkt.reactive.effect.Moments
import dev.toolkt.reactive.test_utils.CellVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class CellLoopedTests {
    private data class Setup(
        val loopedCell: Cell<String>,
        val sampledValue: String,
    )

    @Test
    fun testLooped() {
        val mutableCell = MutableCell.createExternally(
            initialValue = 0,
        )

        val setup = Moments.external {
            Cell.looped(
                placeholderValue = "",
            ) { loopedCell: Cell<String> ->
                Pair(
                    Setup(
                        loopedCell,
                        loopedCell.sample(),
                    ),
                    mutableCell.map { it.toString() },
                )
            }
        }

        assertEquals(
            expected = "",
            actual = setup.sampledValue,
        )

        val cellVerifier = CellVerifier.listenForever(
            cell = setup.loopedCell,
        )

        assertEquals(
            // The old value ("0") of the cell returned from the block is currently ignored
            expected = "",
            actual = cellVerifier.getCurrentValue(),
        )

        assertEquals(
            expected = emptyList(),
            actual = cellVerifier.removeReceivedNewValues(),
        )

        mutableCell.setExternally(1)

        assertEquals(
            expected = "1",
            actual = cellVerifier.getCurrentValue(),
        )

        assertEquals(
            expected = listOf("1"),
            actual = cellVerifier.removeReceivedNewValues(),
        )
    }
}

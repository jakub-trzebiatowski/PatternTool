package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.cell.Cell
import dev.toolkt.reactive.cell.sampleExternally
import dev.toolkt.reactive.effect.Moments
import kotlin.test.Test
import kotlin.test.assertEquals

class EventStreamLoopedTests {
    /**
     * An example entity class that benefits from looping
     */
    private data class TestEntity(
        val stateCell: Cell<String>,
        val inStream: EventStream<Int>,
    ) {
        val outputStream: EventStream<String>
            get() = inStream.map { it.toString() }
    }

    @Test
    fun testLooped() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val entity = Moments.external {
            EventStream.looped { loopedOutStream: EventStream<String> ->
                val testEntity = TestEntity(
                    stateCell = loopedOutStream.hold(""),
                    inStream = eventEmitter,
                )

                Pair(
                    testEntity,
                    testEntity.outputStream,
                )
            }
        }

        assertEquals(
            expected = "",
            actual = entity.stateCell.sampleExternally(),
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = "1",
            actual = entity.stateCell.sampleExternally(),
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = "2",
            actual = entity.stateCell.sampleExternally(),
        )
    }
}

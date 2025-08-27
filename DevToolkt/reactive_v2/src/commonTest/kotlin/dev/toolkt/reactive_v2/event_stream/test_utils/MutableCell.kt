package dev.toolkt.reactive_v2.event_stream.test_utils

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell

// TODO: Rename this eventually to free the name "MutableCell" for an action-enabled variant
class MutableCell<ValueT> private constructor(
    private val eventEmitter: EventEmitter<ValueT>,
    private val cell: Cell<ValueT>,
) {
    companion object {
        fun <ValueT> createExternally(
            initialValue: ValueT,
        ): MutableCell<ValueT> {
            val eventEmitter = EventEmitter.createExternally<ValueT>()


            val cell = Transaction.execute {
                eventEmitter.asStream.hold(initialValue = initialValue)
            }

            return MutableCell(
                eventEmitter = eventEmitter,
                cell = cell,
            )
        }
    }

    val hasListeners: Boolean
        get() = TODO()

    fun setExternally(
        newValue: ValueT,
    ) {
        eventEmitter.emitExternally(
            event = newValue,
        )
    }

    fun sampleExternally(): ValueT {
        TODO()
    }

    val asCell: Cell<ValueT>
        get() = cell
}

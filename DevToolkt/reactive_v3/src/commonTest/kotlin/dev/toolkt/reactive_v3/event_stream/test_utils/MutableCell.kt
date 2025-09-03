package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.OperatedCell

// TODO: Rename this eventually to free the name "MutableCell" for an action-enabled variant
class MutableCell<ValueT> private constructor() {
    companion object {
        fun <ValueT> createExternally(
            initialValue: ValueT,
        ): MutableCell<ValueT> = TODO()
    }

    val hasObservers: Boolean
        get() = TODO()

    fun setExternally(
        newValue: ValueT,
    ) {
        TODO()
    }

    fun sampleExternally(): ValueT = TODO()

    val asCell: Cell<ValueT>
        get() = TODO()
}

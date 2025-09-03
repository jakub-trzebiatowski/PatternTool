package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.OperatedCell
import dev.toolkt.reactive_v3.cell.test_utils.FakeSourceCell

// TODO: Rename this eventually to free the name "MutableCell" for an action-enabled variant
class MutableCell<ValueT> private constructor() {
    companion object {
        internal fun <ValueT> createExternally(
            initialValue: ValueT,
        ): FakeSourceCell<ValueT> = FakeSourceCell(
            initialValue = initialValue,
        )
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

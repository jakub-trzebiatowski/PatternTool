package dev.toolkt.reactive_v2.event_stream.test_utils

import dev.toolkt.reactive_v2.cell.Cell
import dev.toolkt.reactive_v2.cell.IntermediateCell
import dev.toolkt.reactive_v2.cell.impl.MutableCellImpl

// TODO: Rename this eventually to free the name "MutableCell" for an action-enabled variant
class MutableCell<ValueT> private constructor(
    private val mutableCellImpl: MutableCellImpl<ValueT>,
) {
    companion object {
        fun <ValueT> createExternally(
            initialValue: ValueT,
        ): MutableCell<ValueT> = MutableCell(
            mutableCellImpl = MutableCellImpl(
                initialValue = initialValue,
            ),
        )
    }

    val hasObservers: Boolean
        get() = mutableCellImpl.observerCount > 0

    fun setExternally(
        newValue: ValueT,
    ) {
        mutableCellImpl.setExternally(
            newValue = newValue,
        )
    }

    fun sampleExternally(): ValueT = mutableCellImpl.sampleOldValue()

    val asCell: Cell<ValueT>
        get() = IntermediateCell(
            impl = mutableCellImpl,
        )
}

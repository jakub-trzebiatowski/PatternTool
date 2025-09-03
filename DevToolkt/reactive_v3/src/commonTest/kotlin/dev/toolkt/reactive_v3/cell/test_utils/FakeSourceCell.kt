package dev.toolkt.reactive_v3.cell.test_utils

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.LiveCell
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.DynamicCellVertex

internal class FakeSourceCell<ValueT>(
    initialValue: ValueT,
) : LiveCell<ValueT>() {
    private inner class FakeSourceCellVertex(
        initialValue: ValueT,
    ) : DynamicCellVertex<ValueT>() {
        private var mutableValue: ValueT = initialValue

        override fun probeValue(): ValueT = mutableValue

        override fun refresh(): CellVertex<ValueT> = this

        override fun activate() {
        }

        override fun deactivate() {
        }

        fun setExternally(newValue: ValueT) {
            Transaction.propagate { propagationContext ->
                propagateNewValue(
                    newValue = newValue,
                )

                propagationContext.enqueueMutation {
                    mutableValue = newValue
                }
            }
        }
    }

    private val fakeVertex = FakeSourceCellVertex(
        initialValue = initialValue,
    )

    override val vertex: CellVertex<ValueT>
        get() = fakeVertex

    fun setExternally(
        newValue: ValueT,
    ) {
        fakeVertex.setExternally(
            newValue = newValue,
        )
    }

    val observerCount: Int
        get() = fakeVertex.observerCount
}

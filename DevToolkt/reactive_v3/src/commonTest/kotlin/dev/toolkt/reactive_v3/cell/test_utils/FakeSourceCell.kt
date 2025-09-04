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

        private var mutableProbingCount = 0

        val probingCount: Int
            get() = mutableProbingCount

        fun resetProbingCount() {
            mutableProbingCount = 0
        }

        override fun probeValue(): ValueT {
            ++mutableProbingCount
            return mutableValue
        }

        override fun refresh(): CellVertex<ValueT> = this

        override fun activate() {
        }

        override fun deactivate() {
        }

        fun setExternally(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        ) {
            propagateNewValue(
                newValue = newValue,
            )

            propagationContext.enqueueMutation {
                mutableValue = newValue
            }
        }

        fun setExternally(
            newValue: ValueT,
        ) {
            Transaction.propagate { propagationContext ->
                setExternally(
                    propagationContext = propagationContext,
                    newValue = newValue,
                )
            }
        }
    }

    private val fakeVertex = FakeSourceCellVertex(
        initialValue = initialValue,
    )

    override val vertex: CellVertex<ValueT>
        get() = fakeVertex


    /**
     * Use with care!
     */
    fun setExternally(
        newValue: ValueT,
        propagationContext: Transaction.PropagationContext,
    ) {
        fakeVertex.setExternally(
            propagationContext = propagationContext,
            newValue = newValue,
        )
    }

    fun setExternally(
        newValue: ValueT,
    ) {
        fakeVertex.setExternally(
            newValue = newValue,
        )
    }

    fun getAndResetProbingCount(): Int = fakeVertex.probingCount.also {
        fakeVertex.resetProbingCount()
    }

    val observerCount: Int
        get() = fakeVertex.observerCount
}

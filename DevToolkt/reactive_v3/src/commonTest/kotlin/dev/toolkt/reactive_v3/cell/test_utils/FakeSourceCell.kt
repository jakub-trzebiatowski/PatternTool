package dev.toolkt.reactive_v3.cell.test_utils

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.LiveCell
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.DynamicCellVertex

internal class FakeSourceCell<ValueT>(
    initialValue: ValueT,
) : LiveCell<ValueT>() {
    class FakeExternalUpdate<ValueT>(
        val sourceCell: FakeSourceCell<ValueT>,
        val newValue: ValueT,
    ) {
        fun execute(
            propagationContext: Transaction.PropagationContext,
        ) {
            sourceCell.fakeVertex.setExternally(
                propagationContext = propagationContext,
                newValue = newValue,
            )
        }
    }

    companion object {
        fun setMultipleExternally(
            updates: Iterable<FakeExternalUpdate<*>>,
        ) {
            Transaction.propagate { propagationContext ->
                updates.forEach { update ->
                    update.execute(
                        propagationContext = propagationContext,
                    )
                }
            }
        }
    }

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

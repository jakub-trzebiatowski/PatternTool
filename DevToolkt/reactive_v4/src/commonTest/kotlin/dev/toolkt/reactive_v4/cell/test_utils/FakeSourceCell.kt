package dev.toolkt.reactive_v4.cell.test_utils

import dev.toolkt.reactive_v4.MomentContext
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.LiveCell
import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.StatelessCellVertex
import dev.toolkt.reactive_v4.wrap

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
            sourceCell.fakeVertex.process(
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
    ) : StatelessCellVertex<ValueT>() {
        private var mutableValue: ValueT = initialValue

        private var mutableProbingCount = 0

        val probingCount: Int
            get() = mutableProbingCount

        fun resetProbingCount() {
            mutableProbingCount = 0
        }

        override fun computeStableValue(
            probingContext: Transaction.ProbingContext,
        ): ValueT {
            ++mutableProbingCount
            return mutableValue
        }

        override fun computeUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>? {
            TODO("Not yet implemented")
        }

        override fun computeUpdate(
            propagationContext: Transaction.PropagationContext,
        ): Update<ValueT> {
            TODO("Not yet implemented")
        }

        override fun refresh(probingContext: Transaction.ProbingContext): CellVertex<ValueT> = this

        override fun activate(rewiringContext: Transaction.RewiringContext) {
        }

        override fun deactivate(rewiringContext: Transaction.RewiringContext) {
        }

        fun process(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        ) {
            propagateNewValue(
                propagationContext = propagationContext,
                newValue = newValue,
            )

            propagationContext.enqueueMutation {
                mutableValue = newValue
            }
        }

        override fun process(propagationContext: Transaction.PropagationContext) {
            TODO("Not yet implemented")
        }
    }

    private val fakeVertex = FakeSourceCellVertex(
        initialValue = initialValue,
    )

    override fun getPossiblyStaleVertex(): CellVertex<ValueT> = fakeVertex


    override fun getFreshVertex(probingContext: Transaction.ProbingContext): CellVertex<ValueT> = fakeVertex

    /**
     * Set the fake cell's value inside a transaction.
     */
    fun setExternally(
        newValue: ValueT,
    ) {
        Transaction.propagate { propagationContext ->
            fakeVertex.process(
                propagationContext = propagationContext,
                newValue = newValue,
            )
        }
    }

    /**
     * Set the fake cell's value inside a transaction, and run the given block at the end of that transaction.
     */
    fun <ResultT> setExternally(
        newValue: ValueT,
        block: context(MomentContext) () -> ResultT,
    ): ResultT = Transaction.propagate { propagationContext ->
        fakeVertex.process(
            propagationContext = propagationContext,
            newValue = newValue,
        )

        with(propagationContext.wrap()) {
            block()
        }
    }

    fun getAndResetProbingCount(): Int = fakeVertex.probingCount.also {
        fakeVertex.resetProbingCount()
    }

    val observerCount: Int
        get() = fakeVertex.observerCount
}

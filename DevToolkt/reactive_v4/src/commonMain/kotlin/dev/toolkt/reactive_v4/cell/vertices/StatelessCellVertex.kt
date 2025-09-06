package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Entity
import dev.toolkt.reactive_v4.Transaction

internal abstract class StatelessCellVertex<ValueT> : DynamicCellVertex<ValueT>() {
    enum class Mode {
        Inactive, Active,
    }

    internal abstract class Observer<ValueT> : Entity() {

        // propagation phase
        abstract fun handleNewValue(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        )

        // rewiring phase
        abstract fun handleSuccession(
            rewiringContext: Transaction.RewiringContext,
            successorCell: CellVertex<ValueT>,
        )
    }

    final override fun ensureFresh(): CellVertex<ValueT> = when (currentMode) {
        Mode.Inactive -> refresh()
        Mode.Active -> this
    }

    final override fun retrieveValue(): ValueT = probeValue()

    override fun onFirstObserverAdded() {
        activate()
    }

    override fun onLastObserverRemoved() {
        deactivate()
    }

    private val currentMode: Mode
        get() = when {
            observerCount == 0 -> Mode.Inactive
            else -> Mode.Active
        }

    protected fun dispose() {
        TODO()
    }

    // called only if fresh (?)
    protected abstract fun probeValue(): ValueT

    // called only if inactive
    protected abstract fun refresh(): CellVertex<ValueT>


    // called only if fresh
    protected abstract fun activate()

    protected abstract fun deactivate()

}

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
            successorCellVertex: CellVertex<ValueT>,
        )
    }

    final override fun ensureFresh(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT> = when (currentMode) {
        Mode.Inactive -> refresh(
            probingContext = probingContext,
        )

        Mode.Active -> this
    }

    final override fun retrieveStableValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT = computeStableValue(
        probingContext = probingContext,
    )

    final override fun retrieveUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<ValueT>? = computeUpdatedValue(
        propagationContext = propagationContext,
    )

    final override fun retrieveDynamicUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<ValueT> = computeUpdate(
        propagationContext = propagationContext,
    )

    final override fun onFirstObserverAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        activate(rewiringContext)
    }

    final override fun onLastObserverRemoved(rewiringContext: Transaction.RewiringContext) {
        deactivate(rewiringContext)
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
    protected abstract fun computeStableValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT

    protected abstract fun computeUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<ValueT>?

    protected abstract fun computeUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<ValueT>

    // called only if inactive
    protected abstract fun refresh(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT>


    // called only if fresh
    protected abstract fun activate(
        rewiringContext: Transaction.RewiringContext,
    )

    protected abstract fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    )

}

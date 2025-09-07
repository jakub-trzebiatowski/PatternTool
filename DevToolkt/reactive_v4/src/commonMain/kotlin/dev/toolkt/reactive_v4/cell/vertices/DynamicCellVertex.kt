package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.core.platform.addAll
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import dev.toolkt.reactive_v4.cell.OperatedCell
import dev.toolkt.reactive_v4.cell.vertices.StatelessCellVertex.Observer

// TODO: Rename
internal abstract class DynamicCellVertex<ValueT> : CellVertex<ValueT>() {
    final override fun retrieveUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<ValueT> = retrieveDynamicUpdate(
        propagationContext = propagationContext,
    )

    abstract fun retrieveDynamicUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<ValueT>

    private val observers = platformNativeSetOf<Observer<ValueT>>()

    val observerCount: Int
        get() = observers.size

    /**
     * Adds an observer to this cell vertex.
     *
     * Calls [onFirstObserverAdded] if this is the first observer.
     */
    fun addObserver(
        rewiringContext: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ) {
        val wasAdded = observers.add(observer)

        if (!wasAdded) {
            throw IllegalArgumentException("Observer is already added")
        }

        if (observers.size == 1) {
            onFirstObserverAdded(
                rewiringContext = rewiringContext,
            )
        }
    }

    /**
     * Exchanges one observer for one or more observers.
     *
     * Does not call [onFirstObserverAdded] or [onLastObserverRemoved].
     */
    fun exchangeObserver(
        takenObserver: Observer<ValueT>,
        givenObservers: Collection<Observer<ValueT>>,
    ) {
        require(givenObservers.isNotEmpty()) {
            "Given observers must not be empty"
        }

        val wasRemoved = observers.remove(takenObserver)

        if (!wasRemoved) {
            throw IllegalArgumentException("Taken observer is not found")
        }

        observers.addAll(givenObservers)
    }

    /**
     * Removes an observer from this cell vertex.
     *
     * Calls [onLastObserverRemoved] if this was the last observer.
     */
    fun removeObserver(
        rewiringContext: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ) {
        val wasRemoved = observers.remove(observer)

        if (!wasRemoved) {
            throw IllegalArgumentException("Observer is not found")
        }

        if (observers.size == 0) {
            onLastObserverRemoved(
                rewiringContext = rewiringContext,
            )
        }
    }

    // Nuke this?...
    protected fun freeze(
        rewiringContext: Transaction.RewiringContext,
        frozenCell: InertCellVertex<ValueT>,
    ) {
        announceSuccession(
            rewiringContext = rewiringContext,
            successorCell = frozenCell,
        )

    }

    // Nuke this?...
    protected fun migrate(
        rewiringContext: Transaction.RewiringContext,
        targetCell: DynamicCellVertex<ValueT>,
    ) {
        targetCell.observers.addAll(observers)

        announceSuccession(
            rewiringContext = rewiringContext,
            successorCell = targetCell,
        )
    }

    protected fun propagateNewValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        observers.forEach { observer ->
            observer.handleNewValue(
                propagationContext = propagationContext,
                newValue = newValue,
            )
        }
    }

    protected fun announceSuccession(
        rewiringContext: Transaction.RewiringContext,
        successorCell: CellVertex<ValueT>,
    ) {
        observers.forEach { observer ->
            observer.handleSuccession(
                rewiringContext = rewiringContext,
                successorCellVertex = successorCell,
            )
        }

        observers.clear()
    }


    protected abstract fun onFirstObserverAdded(
        rewiringContext: Transaction.RewiringContext,
    )

    protected abstract fun onLastObserverRemoved(
        rewiringContext: Transaction.RewiringContext,
    )

    protected abstract fun process(
        propagationContext: Transaction.PropagationContext,
    )

    final override fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): CellVertex<TransformedValueT> = MapDynamicCellVertex.fresh(
        freshSourceCellVertex = this,
        transform = transform,
    )

    final override fun wrap(): Cell<ValueT> = OperatedCell(
        initialVertex = this,
    )
}

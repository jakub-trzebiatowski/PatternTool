package dev.toolkt.reactive_v3.cell.vertices

import dev.toolkt.core.platform.addAll
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.OperatedCell
import dev.toolkt.reactive_v3.cell.vertices.StatelessCellVertex.Observer

// TODO: Rename
internal abstract class DynamicCellVertex<ValueT> : CellVertex<ValueT>() {
    private val observers = platformNativeSetOf<Observer<ValueT>>()

    val observerCount: Int
        get() = observers.size

    // called only if fresh
    fun addObserver(
        observer: Observer<ValueT>,
    ) {
        val wasAdded = observers.add(observer)

        if (!wasAdded) {
            throw IllegalArgumentException("Observer is already added")
        }

        if (observers.size == 1) {
            onFirstObserverAdded()
        }
    }

    fun removeObserver(
        observer: Observer<ValueT>,
    ) {
        val wasRemoved = observers.remove(observer)

        if (!wasRemoved) {
            throw IllegalArgumentException("Observer is not found")
        }

        if (observers.size == 0) {
            onLastObserverRemoved()
        }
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

    protected fun freeze(
        rewiringContext: Transaction.RewiringContext,
        frozenCell: InertCellVertex<ValueT>,
    ) {
        observers.forEach {
            it.handleSuccession(
                rewiringContext = rewiringContext,
                successorCell = frozenCell,
            )
        }

        observers.clear()
    }

    protected fun migrate(
        rewiringContext: Transaction.RewiringContext,
        targetCell: DynamicCellVertex<ValueT>,
    ) {
        targetCell.observers.addAll(observers)

        observers.forEach {
            it.handleSuccession(
                rewiringContext = rewiringContext,
                successorCell = targetCell,
            )
        }

        observers.clear()
    }

    protected abstract fun onFirstObserverAdded()

    protected abstract fun onLastObserverRemoved()

    final override fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): CellVertex<TransformedValueT> = MapDynamicCellVertex.fresh(
        uncheckedSourceCell = this,
        transform = transform,
    )

    final override fun wrap(): Cell<ValueT> = OperatedCell(
        initialVertex = this,
    )
}

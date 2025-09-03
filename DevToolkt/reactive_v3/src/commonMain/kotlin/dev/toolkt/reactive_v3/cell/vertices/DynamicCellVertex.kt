package dev.toolkt.reactive_v3.cell.vertices

import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.OperatedCell
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex

abstract class DynamicCellVertex<ValueT> : CellVertex<ValueT>() {
    enum class Mode {
        Inactive, Active,
    }

    interface Observer<ValueT> {
        // propagation phase
        fun handleNewValue(
            newValue: ValueT,
        )

        // rewiring phase
        fun handleSuccession(
            successorCell: CellVertex<ValueT>,
        )
    }

    final override fun ensureFresh(): CellVertex<ValueT> = when (currentMode) {
        Mode.Inactive -> refresh()
        Mode.Active -> this
    }

    override fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): CellVertex<TransformedValueT> = MapDynamicCellVertex.fresh(
        uncheckedSourceCell = this,
        transform = transform,
    )

    final override fun retrieveValue(): ValueT = probeValue()

    private val currentMode: Mode
        get() = when {
            observers.size == 0 -> Mode.Inactive
            else -> Mode.Active
        }

    protected fun freeze(
        frozenCell: InertCellVertex<ValueT>,
    ) {
        TODO()
    }

    protected fun migrate(
        targetCell: DynamicCellVertex<ValueT>,
    ) {
        TODO()
    }

    protected fun dispose() {
        TODO()
    }

    protected fun propagateNewValue(
        newValue: ValueT,
    ) {
        observers.forEach { observer ->
            observer.handleNewValue(
                newValue = newValue,
            )
        }
    }

    // called only if fresh (?)
    protected abstract fun probeValue(): ValueT

    // called only if inactive
    protected abstract fun refresh(): CellVertex<ValueT>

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
            activate()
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
            deactivate()
        }
    }

    // called only if fresh
    protected abstract fun activate()

    protected abstract fun deactivate()

    final override fun wrap(): Cell<ValueT> = OperatedCell(
        initialVertex = this,
    )
}

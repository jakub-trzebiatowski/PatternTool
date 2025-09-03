package dev.toolkt.reactive_v3.cell.vertices

import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.cell.OperatedCell
import kotlin.jvm.JvmInline

abstract class DynamicCellVertex<ValueT> : CellVertex<ValueT>() {
    enum class Mode {
        Inactive, Active,
    }

    interface Observer<ValueT> {
        @JvmInline
        value class ValueUpdate<ValueT>(
            val newValue: ValueT,
        )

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
        get() = TODO()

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

    }

    // called only if fresh (?)
    protected abstract fun probeValue(): ValueT

    // called only if inactive
    protected abstract fun refresh(): CellVertex<ValueT>

    // called only if fresh
    fun addObserver(
        observer: Observer<ValueT>,
    ) {
        TODO()
    }

    fun removeObserver(
        observer: Observer<ValueT>,
    ) {
        TODO()
    }

    // called only if fresh
    protected abstract fun activate()

    protected abstract fun deactivate()

    final override fun wrap(): Cell<ValueT> = OperatedCell(
        initialVertex = this,
    )
}

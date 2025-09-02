package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.reactive_v3.Transaction

internal abstract class StatefulCellBaseImpl<ValueT>(
    initialValue: ValueT,
) : CellImpl<ValueT>() {
    private var _currentValue: ValueT = initialValue

    final override fun sampleOldValue(): ValueT {
        return _currentValue
    }

    final override fun storeNewValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        propagationContext.enqueueMutation {
            _currentValue = newValue
        }
    }

    override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Nothing? = null

    final override fun onFirstObserverAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }

    final override fun onLastObserverRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }
}

package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction

internal abstract class StatefulCellBaseImpl<ValueT>(
    initialValue: ValueT,
) : ManagedCellImpl<ValueT>() {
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
        context: Transaction.RewiringContext,
    ) {
    }

    final override fun onLastObserverRemoved(
        context: Transaction.RewiringContext,
    ) {
    }
}

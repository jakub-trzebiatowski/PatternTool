package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell

internal class AltSwitchCellImpl<ValueT> private constructor(
    outerCell: ManagedCellImpl<Cell<ValueT>>,
) : StatelessCellBaseImpl<ValueT>() {
    private val outerCellObservation = outerCell.bindObserver(
        observer = object : Observer<Cell<ValueT>>() {
            override fun handleUpdate(
                propagationContext: Transaction.PropagationContext,
                newValue: Cell<ValueT>,
            ) {
                val newInnerCell = newValue.impl

                updateValue(
                    propagationContext = propagationContext,
                    newValue = newInnerCell.sampleOldValue(),
                )

                val innerCellObservation = ManagedObservation(
                    initialOrigin = newInnerCell as ManagedCellImpl<ValueT>,
                    observer = innerCellObserver,
                )

                propagationContext.enqueueRewiring { rewiringContext ->
                    innerCellObservation.unobserve(
                        rewiringContext = rewiringContext,
                    )

                    innerCellObservation.relink(
                        newOrigin = newInnerCell as ManagedCellImpl<ValueT>,
                    )

                    innerCellObservation.observe(
                        rewiringContext = rewiringContext,
                    )
                }
            }
        },
    )

    private val innerCellObserver = object : Observer<ValueT>() {
        override fun handleUpdate(
            propagationContext: Transaction.PropagationContext,
            newValue: ValueT,
        ) {
            updateValue(
                propagationContext = propagationContext,
                newValue = newValue,
            )
        }
    }

    override fun computeValue(): ValueT {
        val currentOuterCell = outerCellObservation.linkedOrigin.sampleOldValue()
        return currentOuterCell.impl.sampleOldValue()
    }

    override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        outerCellObservation.observe(
            rewiringContext = rewiringContext,
        )
    }

    override fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        outerCellObservation.unobserve(
            rewiringContext = rewiringContext,
        )
    }
}

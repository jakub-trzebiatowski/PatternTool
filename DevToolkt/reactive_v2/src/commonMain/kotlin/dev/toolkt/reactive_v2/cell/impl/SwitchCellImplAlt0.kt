package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell

internal class SwitchCellImplAlt0<ValueT> private constructor(
    outerCell: CellImpl<Cell<ValueT>>,
) : StatelessCellBaseImpl<ValueT>() {
    private val outerCellObservation = outerCell.bindObserver(
        observer = object : Observer<Cell<ValueT>>() {
            override fun handleUpdate(
                propagationContext: Transaction.PropagationContext,
                newValue: Cell<ValueT>,
                isFreezing: Boolean,
            ) {
                val newInnerCell = newValue.impl

                updateValue(
                    propagationContext = propagationContext,
                    newValue = newInnerCell.sampleOldValue(),
                )

                val innerCellObservation = ManagedObservation(
                    initialOrigin = newInnerCell as CellImpl<ValueT>,
                    observer = innerCellObserver,
                )

                propagationContext.enqueueRewiring { rewiringContext ->
                    innerCellObservation.unobserve(
                        rewiringContext = rewiringContext,
                    )

                    innerCellObservation.relink(
                        newOrigin = newInnerCell as CellImpl<ValueT>,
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
            isFreezing: Boolean,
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

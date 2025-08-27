package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell

internal class SwitchCellImpl<ValueT> private constructor(
    source: ManagedCellImpl<Cell<ValueT>>,
) : StatelessCellImpl<
        /* ValueT = */ ValueT,
        /* ModeT = */ SwitchCellImpl.Mode<ValueT>,
        /* InertModeT = */ SwitchCellImpl.InertMode<ValueT>,
        /* ActiveModeT = */ SwitchCellImpl.ActiveMode<ValueT>,
        >(
    initialMode = InertMode(
        outerCell = source,
    ),
) {
    sealed interface Mode<ValueT>

    data class InertMode<ValueT>(
        val outerCell: CellBaseImpl<Cell<ValueT>>,
    ) : Mode<ValueT>

    class ActiveMode<ValueT>(
        val outerCellObservation: Observation<Cell<ValueT>>,
    ) : Mode<ValueT>

    override fun asInertMode(
        mode: Mode<ValueT>,
    ): InertMode<ValueT>? = mode as? InertMode<ValueT>

    override fun asActiveMode(
        mode: Mode<ValueT>,
    ): ActiveMode<ValueT>? = mode as? ActiveMode<ValueT>

    override fun enterInertMode(
        context: Transaction.RewiringContext,
        previousMode: ActiveMode<ValueT>,
    ): InertMode<ValueT> {
        val sourceCell = previousMode.outerCellObservation.unobserve(
            context = context,
        )

        return InertMode(
            outerCell = sourceCell,
        )
    }

    override fun enterActiveMode(
        context: Transaction.RewiringContext,
        previousMode: InertMode<ValueT>,
    ): ActiveMode<ValueT> {
        val sourceHandle = previousMode.outerCell.observe(
            context = context,
            observer = object : Observer<Cell<ValueT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: Cell<ValueT>,
                ) {
                    TODO("Not yet implemented")
                }
            },
        )

        return ActiveMode(
            outerCellObservation = sourceHandle,
        )
    }

    override fun sampleOldValue(): ValueT {
        TODO("Not yet implemented")
    }
}

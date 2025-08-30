package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell

internal class SwitchCellImpl<ValueT> private constructor(
    source: CellImpl<Cell<ValueT>>,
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
    sealed interface Mode<ValueT> {
        val currentOuterCell: CellImpl<Cell<ValueT>>
    }

    data class InertMode<ValueT>(
        val outerCell: CellImpl<Cell<ValueT>>,
    ) : Mode<ValueT> {
        override val currentOuterCell: CellImpl<Cell<ValueT>>
            get() = outerCell
    }

    class ActiveMode<ValueT>(
        val outerCellObservation: Observation<Cell<ValueT>>,
    ) : Mode<ValueT> {
        override val currentOuterCell: CellImpl<Cell<ValueT>>
            get() = outerCellObservation.linkedOrigin
    }

    override fun asInertMode(
        mode: Mode<ValueT>,
    ): InertMode<ValueT>? = mode as? InertMode<ValueT>

    override fun asActiveMode(
        mode: Mode<ValueT>,
    ): ActiveMode<ValueT>? = mode as? ActiveMode<ValueT>

    override fun buildInertMode(
        context: Transaction.RewiringContext,
        previousMode: ActiveMode<ValueT>,
    ): InertMode<ValueT> {
        val sourceCell = previousMode.outerCellObservation.unobserve(
            rewiringContext = context,
        )

        return InertMode(
            outerCell = sourceCell,
        )
    }

    override fun buildActiveMode(
        context: Transaction.RewiringContext,
        previousMode: InertMode<ValueT>,
    ): ActiveMode<ValueT> {
        val sourceHandle = previousMode.outerCell.observe(
            rewiringContext = context,
            observer = object : Observer<Cell<ValueT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: Cell<ValueT>,
                    isFreezing: Boolean,
                ) {
                    TODO("Not yet implemented")
                }
            },
        )

        return ActiveMode(
            outerCellObservation = sourceHandle,
        )
    }

    override fun computeValue(): ValueT {
        val currentInnerCell = currentMode.currentOuterCell.sampleOldValue()
        return currentInnerCell.impl.sampleOldValue()
    }
}

package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.MapEventStreamImpl

internal class MapCellImpl<ValueT, TransformedValueT>(
    source: ManagedCellImpl<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : StatelessCellImpl<
        /* ValueT = */ TransformedValueT,
        /* ModeT = */ MapCellImpl.Mode<ValueT>,
        /* InertModeT = */ MapCellImpl.InertMode<ValueT>,
        /* ActiveModeT = */ MapCellImpl.ActiveMode<ValueT>,
        >(
    initialMode = InertMode(
        sourceCell = source,
    ),
) {
    override fun sampleOldValue(): TransformedValueT {
        TODO("Not yet implemented")
    }

    sealed interface Mode<ValueT> {
        val currentSourceCell: CellBaseImpl<ValueT>
    }

    data class InertMode<ValueT>(
        val sourceCell: CellBaseImpl<ValueT>,
    ) : Mode<ValueT> {
        override val currentSourceCell: CellBaseImpl<ValueT>
            get() = sourceCell
    }

    class ActiveMode<ValueT>(
        val sourceCellObservation: Observation<ValueT>,
    ) : Mode<ValueT> {
        override val currentSourceCell: CellBaseImpl<ValueT>
            get() = sourceCellObservation.linkedOrigin
    }

    override val newValues: EventStreamImpl<TransformedValueT>
        get() = MapEventStreamImpl(
            sourceEventStream = currentMode.currentSourceCell.newValues,
            transform = transform,
        )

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
        val sourceCell = previousMode.sourceCellObservation.unobserve(
            context = context,
        )

        return InertMode(
            sourceCell = sourceCell,
        )
    }

    override fun enterActiveMode(
        context: Transaction.RewiringContext,
        previousMode: InertMode<ValueT>,
    ): ActiveMode<ValueT> {
        val sourceObservation = previousMode.sourceCell.observe(
            context = context,
            observer = object : Observer<ValueT>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: ValueT,
                ) {
                    updateValue(
                        propagationContext = propagationContext,
                        newValue = null as TransformedValueT,
                    )
                }
            },
        )

        return ActiveMode(
            sourceCellObservation = sourceObservation,
        )
    }
}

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
    sealed interface Mode<ValueT> {
        val currentSourceCell: CellImpl<ValueT>
    }

    data class InertMode<ValueT>(
        val sourceCell: CellImpl<ValueT>,
    ) : Mode<ValueT> {
        override val currentSourceCell: CellImpl<ValueT>
            get() = sourceCell
    }

    class ActiveMode<ValueT>(
        val sourceCellObservation: Observation<ValueT>,
    ) : Mode<ValueT> {
        override val currentSourceCell: CellImpl<ValueT>
            get() = sourceCellObservation.linkedOrigin
    }

    override val newValues: EventStreamImpl<TransformedValueT>
        get() = MapEventStreamImpl(
            sourceEventStream = currentMode.currentSourceCell.newValues,
            transform = transform,
        )

    override fun computeValue(): TransformedValueT = transform(
        currentMode.currentSourceCell.sampleOldValue(),
    )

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
        val sourceCell = previousMode.sourceCellObservation.unobserve(
            context = context,
        )

        return InertMode(
            sourceCell = sourceCell,
        )
    }

    override fun buildActiveMode(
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

    override fun storeNewValue(
        propagationContext: Transaction.PropagationContext,
        newValue: TransformedValueT,
    ) {
        TODO("Not yet implemented")
    }
}

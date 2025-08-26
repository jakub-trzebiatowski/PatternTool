package dev.toolkt.reacitve_ng.cell_ng

import dev.toolkt.reacitve_ng.event_stream_ng.EventStreamImpl
import dev.toolkt.reacitve_ng.event_stream_ng.MapEventStreamImpl
import dev.toolkt.reactive.effect.MomentContext

internal class MapCellImpl<ValueT, TransformedValueT>(
    source: CellImpl<ValueT>,
    private val transform: context(MomentContext) (ValueT) -> TransformedValueT,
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

    override fun asInertMode(
        mode: Mode<ValueT>,
    ): InertMode<ValueT>? = mode as? InertMode<ValueT>

    override fun asActiveMode(
        mode: Mode<ValueT>,
    ): ActiveMode<ValueT>? = mode as? ActiveMode<ValueT>

    override fun enterInertMode(
        previousMode: ActiveMode<ValueT>,
    ): InertMode<ValueT> {
        val sourceCell = previousMode.sourceCellObservation.unobserve()

        return InertMode(
            sourceCell = sourceCell,
        )
    }

    override fun enterActiveMode(
        previousMode: InertMode<ValueT>,
    ): ActiveMode<ValueT> {
        val sourceHandle = previousMode.sourceCell.observe(
            observer = object : Observer<ValueT>() {
                override fun handleUpdate(
                    newValue: ValueT,
                ) {
                    updateValue(
                        newValue = null as TransformedValueT,
                    )
                }
            },
        )

        return ActiveMode(
            sourceCellObservation = sourceHandle,
        )
    }
}

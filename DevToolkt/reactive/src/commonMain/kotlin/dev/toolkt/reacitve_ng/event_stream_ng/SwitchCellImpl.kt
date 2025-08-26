package dev.toolkt.reacitve_ng.event_stream_ng

internal class SwitchCellImpl<ValueT> private constructor(
    source: CellImpl<CellNg<ValueT>>,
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
        val outerCell: CellImpl<CellNg<ValueT>>,
    ) : Mode<ValueT>

    class ActiveMode<ValueT>(
        val outerCellObservationLink: ObservationLink<CellNg<ValueT>>,
    ) : Mode<ValueT>

    override fun asInertMode(
        mode: Mode<ValueT>,
    ): InertMode<ValueT>? = mode as? InertMode<ValueT>

    override fun asActiveMode(
        mode: Mode<ValueT>,
    ): ActiveMode<ValueT>? = mode as? ActiveMode<ValueT>

    override fun enterInertMode(
        previousMode: ActiveMode<ValueT>,
    ): InertMode<ValueT> {
        val sourceCell = previousMode.outerCellObservationLink.unobserve()

        return InertMode(
            outerCell = sourceCell,
        )
    }

    override fun enterActiveMode(
        previousMode: InertMode<ValueT>,
    ): ActiveMode<ValueT> {
        val sourceHandle = previousMode.outerCell.observe(
            observer = object : LinkedObserver<CellNg<ValueT>>() {
                override fun handleUpdate(newValue: CellNg<ValueT>) {
                    TODO("Not yet implemented")
                }
            },
        )

        return ActiveMode(
            outerCellObservationLink = sourceHandle,
        )
    }
}

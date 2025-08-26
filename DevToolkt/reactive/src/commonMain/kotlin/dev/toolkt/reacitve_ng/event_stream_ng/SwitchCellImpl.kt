package dev.toolkt.reacitve_ng.event_stream_ng

internal class SwitchCellImpl<ValueT> private constructor(
    source: CellImpl<CellNg<ValueT>>,
) : StatelessCellImpl<
        ValueT,
        SwitchCellImpl.SwitchInertMode<ValueT>,
        SwitchCellImpl.SwitchActiveMode<ValueT>,
        >(
    initialMode = SwitchInertMode(
        source = source,
    ),
) {
    data class SwitchInertMode<EventT>(
        val source: CellImpl<CellNg<EventT>>,
    ) : InertMode

    class SwitchActiveMode<EventT>(
        val sourceObservationHandle: ObservationLink<CellNg<EventT>>,
    ) : ActiveMode {

    }

    override fun enterInertMode(
        previousState: SwitchActiveMode<ValueT>,
    ): SwitchInertMode<ValueT> {
        val sourceCell = previousState.sourceObservationHandle.unobserve()

        return SwitchInertMode(
            source = sourceCell,
        )
    }

    override fun enterActiveMode(
        previousState: SwitchInertMode<ValueT>,
    ): SwitchActiveMode<ValueT> {
        val sourceHandle = previousState.source.observe(
            observer = object : LinkedObserver<CellNg<ValueT>>() {
                override fun handleUpdate(newValue: CellNg<ValueT>) {
                    TODO("Not yet implemented")
                }
            },
        )

        return SwitchActiveMode(
            sourceObservationHandle = sourceHandle,
        )
    }
}

package dev.toolkt.reacitve_ng.event_stream_ng

internal class SwitchCellImpl<ValueT> private constructor(
    source: CellImpl<CellNg<ValueT>>,
) : StatelessCellImpl<
        ValueT,
        SwitchCellImpl.SwitchIdleState<ValueT>,
        SwitchCellImpl.SwitchActiveState<ValueT>,
        >(
    initialState = SwitchIdleState(
        source = source,
    ),
) {
    data class SwitchIdleState<EventT>(
        val source: CellImpl<CellNg<EventT>>,
    ) : IdleState

    class SwitchActiveState<EventT>(
        val sourceObservationHandle: ObservationLink<CellNg<EventT>>,
    ) : ActiveState {

    }

    override fun enterIdleState(
        previousState: SwitchActiveState<ValueT>,
    ): SwitchIdleState<ValueT> {
        val sourceCell = previousState.sourceObservationHandle.unobserve()

        return SwitchIdleState(
            source = sourceCell,
        )
    }

    override fun enterActiveState(
        previousState: SwitchIdleState<ValueT>,
    ): SwitchActiveState<ValueT> {
        val sourceHandle = previousState.source.observe(
            observer = object : LinkedObserver<CellNg<ValueT>>() {
                override fun handle(newValue: CellNg<ValueT>) {
                    TODO("Not yet implemented")
                }
            },
        )

        return SwitchActiveState(
            sourceObservationHandle = sourceHandle,
        )
    }
}

package dev.toolkt.reacitve_ng.event_stream_ng

internal class DivertEventStreamImpl<EventT> private constructor(
    source: CellImpl<EventStreamNg<EventT>>,
) : StatelessEventStreamImpl<
        EventT,
        DivertEventStreamImpl.DivertIdleState<EventT>,
        DivertEventStreamImpl.DivertActiveState<EventT>,
        >(
    initialState = DivertIdleState(
        source = source,
    ),
) {
    data class DivertIdleState<EventT>(
        val source: CellImpl<EventStreamNg<EventT>>,
    ) : IdleState

    class DivertActiveState<EventT>(
        val sourceObservationHandle: ObservationLink<EventStreamNg<EventT>>,
    ) : ActiveState {

    }

    override fun enterIdleState(
        previousState: DivertActiveState<EventT>,
    ): DivertIdleState<EventT> {
        val sourceCell = previousState.sourceObservationHandle.unobserve()

        return DivertIdleState(
            source = sourceCell,
        )
    }

    override fun enterActiveState(
        previousState: DivertIdleState<EventT>,
    ): DivertActiveState<EventT> {
        val sourceHandle = previousState.source.observe(
            observer = object : LinkedObserver<EventStreamNg<EventT>>() {
                override fun handle(newValue: EventStreamNg<EventT>) {
                    TODO("Not yet implemented")
                }
            },
        )

        return DivertActiveState(
            sourceObservationHandle = sourceHandle,
        )
    }
}

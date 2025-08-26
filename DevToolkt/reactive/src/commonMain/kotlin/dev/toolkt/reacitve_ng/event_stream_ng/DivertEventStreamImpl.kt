package dev.toolkt.reacitve_ng.event_stream_ng

internal class DivertEventStreamImpl<EventT> private constructor(
    source: CellImpl<EventStreamNg<EventT>>,
) : StatelessEventStreamImpl<
        EventT,
        DivertEventStreamImpl.DivertIdleMode<EventT>,
        DivertEventStreamImpl.DivertLiveMode<EventT>,
        >(
    initialMode = DivertIdleMode(
        source = source,
    ),
) {
    data class DivertIdleMode<EventT>(
        val source: CellImpl<EventStreamNg<EventT>>,
    ) : IdleMode

    class DivertLiveMode<EventT>(
        val sourceObservationHandle: ObservationLink<EventStreamNg<EventT>>,
    ) : LiveMode {

    }

    override fun enterIdleMode(
        previousState: DivertLiveMode<EventT>,
    ): DivertIdleMode<EventT> {
        val sourceCell = previousState.sourceObservationHandle.unobserve()

        return DivertIdleMode(
            source = sourceCell,
        )
    }

    override fun enterLiveMode(
        previousState: DivertIdleMode<EventT>,
    ): DivertLiveMode<EventT> {
        val sourceHandle = previousState.source.observe(
            observer = object : LinkedObserver<EventStreamNg<EventT>>() {
                override fun handleUpdate(newValue: EventStreamNg<EventT>) {
                    TODO("Not yet implemented")
                }
            },
        )

        return DivertLiveMode(
            sourceObservationHandle = sourceHandle,
        )
    }
}

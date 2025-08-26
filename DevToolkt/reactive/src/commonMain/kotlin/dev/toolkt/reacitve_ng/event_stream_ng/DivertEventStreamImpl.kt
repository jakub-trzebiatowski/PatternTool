package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.reacitve_ng.event_stream_ng.CellImpl.UpdatedValuesEventStreamImpl

internal class DivertEventStreamImpl<EventT> private constructor(
    source: CellImpl<EventStreamNg<EventT>>,
) : StatelessEventStreamImpl<
        /* EventT = */ EventT,
        /* ModeT = */ DivertEventStreamImpl.Mode<EventT>,
        /* IdleModeT = */ DivertEventStreamImpl.IdleMode<EventT>,
        /* LiveModeT = */ DivertEventStreamImpl.LiveMode<EventT>,
        >(
    initialMode = IdleMode(
        source = source,
    ),
) {
    sealed interface Mode<EventT>

    data class IdleMode<EventT>(
        val source: CellImpl<EventStreamNg<EventT>>,
    ) : Mode<EventT>

    class LiveMode<EventT>(
        val sourceObservationLink: ObservationLink<EventStreamNg<EventT>>,
    ) : Mode<EventT>

    override fun asIdleMode(
        mode: Mode<EventT>,
    ): IdleMode<EventT>? = mode as? IdleMode<EventT>

    override fun asLiveMode(
        mode: Mode<EventT>,
    ): LiveMode<EventT>? = mode as? LiveMode<EventT>

    override fun enterIdleMode(
        previousState: LiveMode<EventT>,
    ): IdleMode<EventT> {
        val sourceCell = previousState.sourceObservationLink.unobserve()

        return IdleMode(
            source = sourceCell,
        )
    }

    override fun enterLiveMode(
        previousState: IdleMode<EventT>,
    ): LiveMode<EventT> {
        val sourceHandle = previousState.source.observe(
            observer = object : LinkedObserver<EventStreamNg<EventT>>() {
                override fun handleUpdate(newValue: EventStreamNg<EventT>) {
                    TODO("Not yet implemented")
                }
            },
        )

        return LiveMode(
            sourceObservationLink = sourceHandle,
        )
    }
}

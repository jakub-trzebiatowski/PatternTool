package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellBaseImpl
import dev.toolkt.reactive_v2.cell.impl.ManagedCellImpl
import dev.toolkt.reactive_v2.cell.impl.Observation
import dev.toolkt.reactive_v2.cell.impl.Observer
import dev.toolkt.reactive_v2.event_stream.EventStream

internal class DivertEventStreamImpl<EventT> private constructor(
    source: ManagedCellImpl<EventStream<EventT>>,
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
        val source: CellBaseImpl<EventStream<EventT>>,
    ) : Mode<EventT>

    class LiveMode<EventT>(
        val sourceObservation: Observation<EventStream<EventT>>,
    ) : Mode<EventT>

    override fun asIdleMode(
        mode: Mode<EventT>,
    ): IdleMode<EventT>? = mode as? IdleMode<EventT>

    override fun asLiveMode(
        mode: Mode<EventT>,
    ): LiveMode<EventT>? = mode as? LiveMode<EventT>

    override fun enterIdleMode(
        context: Transaction.RewiringContext,
        previousState: LiveMode<EventT>,
    ): IdleMode<EventT> {
        val sourceCell = previousState.sourceObservation.unobserve(
            context = context,
        )

        return IdleMode(
            source = sourceCell,
        )
    }

    override fun enterLiveMode(
        context: Transaction.RewiringContext,
        previousState: IdleMode<EventT>,
    ): LiveMode<EventT> {
        val sourceHandle = previousState.source.observe(
            context = context,
            observer = object : Observer<EventStream<EventT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: EventStream<EventT>,
                ) {
                    TODO("Not yet implemented")
                }
            },
        )

        return LiveMode(
            sourceObservation = sourceHandle,
        )
    }
}

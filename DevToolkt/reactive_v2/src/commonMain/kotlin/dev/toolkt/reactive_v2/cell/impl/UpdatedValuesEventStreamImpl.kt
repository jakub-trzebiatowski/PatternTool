package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.StatelessEventStreamImpl

/**
 * A straightforward event stream implementation that emits the updated (new)
 * values of this cell whenever it updates.
 *
 * While this implementation should always be correct and have a slight
 * performance benefit (it reuses the new value computed by the cell),
 * it always keeps a strong reference to the original cell, which might
 * keep it (and its dependencies) non-collectible.
 */
internal class UpdatedValuesEventStreamImpl<ValueT>(
    source: CellImpl<ValueT>,
) : StatelessEventStreamImpl<
        /* EventT = */ ValueT,
        /* ModeT = */ UpdatedValuesEventStreamImpl.Mode<ValueT>,
        /* IdleModeT = */ UpdatedValuesEventStreamImpl.IdleMode<ValueT>,
        /* LiveModeT = */ UpdatedValuesEventStreamImpl.LiveMode<ValueT>,
        >(
    initialMode = IdleMode(
        source = source,
    )
) {
    sealed interface Mode<ValueT>

    data class IdleMode<ValueT>(
        val source: CellImpl<ValueT>,
    ) : Mode<ValueT>

    data class LiveMode<ValueT>(
        val sourceObservation: Observation<ValueT>,
    ) : Mode<ValueT>

    override fun asIdleMode(
        mode: Mode<ValueT>,
    ): IdleMode<ValueT>? = mode as? IdleMode<ValueT>

    override fun asLiveMode(
        mode: Mode<ValueT>,
    ): LiveMode<ValueT>? = mode as? LiveMode<ValueT>

    override fun enterIdleMode(
        context: Transaction.RewiringContext,
        previousState: LiveMode<ValueT>,
    ): IdleMode<ValueT> = IdleMode(
        source = previousState.sourceObservation.unobserve(
            rewiringContext = context,
        ),
    )

    override fun enterLiveMode(
        context: Transaction.RewiringContext,
        previousState: IdleMode<ValueT>,
    ): LiveMode<ValueT> = LiveMode(
        sourceObservation = previousState.source.observe(
            rewiringContext = context,
            observer = object : Observer<ValueT>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    valueUpdate: CellImpl.ValueUpdate<ValueT>?,
                    isFreezing: Boolean,
                ) {
                    notifySubscribers(
                        propagationContext = propagationContext,
                        eventOccurrence = valueUpdate?.let {
                            EventOccurrence(
                                event = it.newValue,
                            )
                        },
                        isTerminating = isFreezing,
                    )
                }
            },
        ),
    )

    override fun resolve(): EventStreamImpl<ValueT> {
        TODO()
    }

    override val isTerminated: Boolean
        get() = TODO("Not yet implemented")
}
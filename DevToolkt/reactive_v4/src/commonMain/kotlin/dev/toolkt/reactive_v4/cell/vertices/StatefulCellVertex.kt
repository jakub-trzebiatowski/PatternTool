package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.event_stream.vertices.AudibleEventStreamVertex
import dev.toolkt.reactive_v4.event_stream.vertices.AudibleEventStreamVertex.ReachingWeakListener
import dev.toolkt.reactive_v4.event_stream.vertices.EventStreamVertex
import dev.toolkt.reactive_v4.event_stream.vertices.SilentEventStreamVertex
import dev.toolkt.reactive_v4.globalFinalizationRegistry

internal class StatefulCellVertex<ValueT> private constructor(
    initialValue: ValueT,
    private val takenValuesBox: TakenValuesBox<ValueT>,
) : DynamicCellVertex<ValueT>() {
    private class TakenValuesBox<ValueT>(
        var takenValues: EventStreamVertex<ValueT>,
    )

    companion object {
        fun <ValueT> construct(
            propagationContext: Transaction.PropagationContext,
            initialValue: ValueT,
            initialTakenValues: AudibleEventStreamVertex<ValueT>,
        ): StatefulCellVertex<ValueT> {
            val takenValuesBox = TakenValuesBox(
                takenValues = initialTakenValues,
            )

            return StatefulCellVertex(
                initialValue = initialValue,
                takenValuesBox = takenValuesBox,
            ).apply {
                val self = this

                val weakListener = object : ReachingWeakListener<StatefulCellVertex<ValueT>, ValueT>(
                    target = self,
                ) {
                    override fun handleEventWeakReaching(
                        propagationContext: Transaction.PropagationContext,
                        target: StatefulCellVertex<ValueT>,
                        event: ValueT,
                    ) {
                        val self = target
                        val newValue = event

                        self.propagateNewValue(
                            propagationContext = propagationContext,
                            newValue = newValue,
                        )

                        propagationContext.enqueueMutation {
                            self.mutableCurrentValue = newValue
                        }
                    }

                    override fun handleRedirectionWeakReaching(
                        rewiringContext: Transaction.RewiringContext,
                        target: StatefulCellVertex<ValueT>,
                        targetEventStream: EventStreamVertex<ValueT>,
                    ) {
                        val self = target

                        takenValuesBox.takenValues = targetEventStream

                        if (targetEventStream is SilentEventStreamVertex) {
                            self.freeze(
                                // FIXME: Atomicity? What if the source event stream updates and terminates at the same time?
                                rewiringContext, ConstCellVertex(
                                    constValue = self.mutableCurrentValue,
                                )
                            )
                        }
                    }
                }

                propagationContext.enqueueRewiring { rewiringContext ->
                    initialTakenValues.addListener(
                        listener = weakListener,
                    )
                    // TODO: Unregister when terminated?

                    val cleanable = globalFinalizationRegistry.register(
                        target = this,
                    ) {
                        // Do we need a full-blown transaction? Can rewiring cause observable mutations / follow-ups?
                        Transaction.propagate { propagationContext ->
                            propagationContext.enqueueRewiring { rewiringContext ->
                                when (val takenValues = takenValuesBox.takenValues) {
                                    is AudibleEventStreamVertex -> {
                                        takenValues.removeListener(
                                            listener = weakListener,
                                        )
                                    }

                                    SilentEventStreamVertex -> {
                                        throw IllegalStateException("The taken values event stream is already silent")
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    private val takenValues: EventStreamVertex<ValueT>
        get() = takenValuesBox.takenValues

    private var mutableCurrentValue: ValueT = initialValue

    override fun ensureFresh(probingContext: Transaction.ProbingContext): CellVertex<ValueT> = when (takenValues) {
        SilentEventStreamVertex -> ConstCellVertex(
            constValue = mutableCurrentValue,
        )

        is AudibleEventStreamVertex<ValueT> -> this
    }

    override fun retrieveStableValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT = mutableCurrentValue

    override fun retrieveUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<ValueT>? {
        TODO("Not yet implemented")
    }

    override fun retrieveDynamicUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<ValueT> {
        TODO("Not yet implemented")
    }

    override fun onFirstObserverAdded(rewiringContext: Transaction.RewiringContext) {
    }

    override fun onLastObserverRemoved(rewiringContext: Transaction.RewiringContext) {
    }

    override fun process(propagationContext: Transaction.PropagationContext) {
        TODO("Not yet implemented")
    }
}

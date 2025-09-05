package dev.toolkt.reactive_v3.cell.vertices

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertexBase
import dev.toolkt.reactive_v3.event_stream.vertices.AudibleEventStreamVertexBase.WeakListener
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.SilentEventStreamVertex
import dev.toolkt.reactive_v3.globalFinalizationRegistry

internal class StatefulCellVertex<ValueT> private constructor(
    initialValue: ValueT,
    initialTakenValues: AudibleEventStreamVertexBase<ValueT>,
) : DynamicCellVertexBase<ValueT>() {
    private var takenValues: EventStreamVertex<ValueT> = initialTakenValues

    companion object {
        fun <ValueT> construct(
            propagationContext: Transaction.PropagationContext,
            initialValue: ValueT,
            takenValues: AudibleEventStreamVertexBase<ValueT>,
        ): StatefulCellVertex<ValueT> = StatefulCellVertex(
            initialValue = initialValue,
            initialTakenValues = takenValues,
        ).apply {
            val weakListener = object : WeakListener<StatefulCellVertex<ValueT>, ValueT>(
                target = this,
            ) {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    target: StatefulCellVertex<ValueT>,
                    event: ValueT,
                ) {
                    val self = target
                    val newValue = event

                    self.propagateNewValue(
                        newValue = newValue,
                    )

                    propagationContext.enqueueMutation {
                        mutableCurrentValue = newValue
                    }
                }

                override fun handleRedirection(
                    target: StatefulCellVertex<ValueT>,
                    targetEventStream: EventStreamVertex<ValueT>,
                ) {
                    val self = target

                    self.takenValues = targetEventStream

                    if (targetEventStream is SilentEventStreamVertex) {
                        self.freeze(
                            // FIXME: Atomicity? What if the source event stream updates and terminates at the same time?
                            ConstCellVertex(
                                constValue = mutableCurrentValue,
                            )
                        )
                    }
                }
            }

            propagationContext.enqueueRewiring { rewiringContext ->
                takenValues.addListener(
                    listener = weakListener,
                )

                // TODO: Unregister when terminated?
                globalFinalizationRegistry.register(
                    target = this,
                ) {
                    // Do we need a full-blown transaction? Can rewiring cause observable mutations / follow-ups?
                    Transaction.propagate { propagationContext ->
                        propagationContext.enqueueRewiring { rewiringContext ->
                            takenValues.removeListener(
                                listener = weakListener,
                            )
                        }
                    }
                }
            }
        }
    }

    private var mutableCurrentValue: ValueT = initialValue

    override fun ensureFresh(): CellVertex<ValueT> = when (takenValues) {
        SilentEventStreamVertex -> ConstCellVertex(
            constValue = mutableCurrentValue,
        )

        is AudibleEventStreamVertexBase<ValueT> -> this
    }

    override fun retrieveValue(): ValueT = mutableCurrentValue

    override fun onFirstObserverAdded() {
    }

    override fun onLastObserverRemoved() {
    }
}

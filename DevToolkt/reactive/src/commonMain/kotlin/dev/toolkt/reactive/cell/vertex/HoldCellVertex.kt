package dev.toolkt.reactive.cell.vertex

import dev.toolkt.reactive.effect.Transaction
import dev.toolkt.reactive.event_stream.EventStream
import dev.toolkt.reactive.event_stream.UnconditionalTargetingListener
import dev.toolkt.reactive.event_stream.VertexEventStream
import dev.toolkt.reactive.event_stream.subscribeNowWeak
import dev.toolkt.reactive.event_stream.vertex.EventStreamVertex

internal class HoldCellVertex<ValueT> private constructor(
    override val stateVertex: InherentStateVertex<ValueT>,
) : CellVertex<ValueT>() {
    companion object {
        /**
         * This method should be called during the propagation phase.
         */
        fun <ValueT> create(
            transaction: Transaction,
            initialValue: ValueT,
            newValues: EventStream<ValueT>,
        ): HoldCellVertex<ValueT> {
            newValues as VertexEventStream<ValueT> // FIXME: Remove this cast

            val stateVertex = InherentStateVertex(
                initialValue = initialValue,
            )

            return HoldCellVertex(
                stateVertex = stateVertex,
            ).apply {
                transaction.enqueueMutation {
                    initialize(
                        newValuesVertex = newValues.vertex.also { newValuesVertex ->
                            newValuesVertex.subscribeNowWeak(
                                target = stateVertex,
                                listener = object :
                                    UnconditionalTargetingListener<InherentStateVertex<ValueT>, ValueT>() {
                                    override fun handleUnconditionally(
                                        transaction: Transaction,
                                        target: InherentStateVertex<ValueT>,
                                        event: ValueT,
                                    ) {
                                        val stateVertex = target
                                        val newValue = event

                                        transaction.enqueueMutation {
                                            stateVertex.updateValue(
                                                newValue = newValue,
                                            )
                                        }
                                    }
                                },
                            )
                        },
                    )
                }
            }
        }
    }

    private var _newValuesVertex: EventStreamVertex<ValueT>? = null

    override val newValuesVertex: EventStreamVertex<ValueT>
        get() = _newValuesVertex ?: throw IllegalStateException("HoldCellVertex is not initialized yet")

    private fun initialize(
        newValuesVertex: EventStreamVertex<ValueT>,
    ) {
        if (_newValuesVertex != null) {
            throw IllegalStateException("HoldCellVertex is already initialized")
        }

        _newValuesVertex = newValuesVertex
    }
}

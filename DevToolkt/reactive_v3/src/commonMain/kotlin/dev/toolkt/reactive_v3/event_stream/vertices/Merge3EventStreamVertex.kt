package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Transaction

internal class Merge3EventStreamVertex<EventT> private constructor(
    initialSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
    initialSourceEventStream2: AudibleEventStreamVertexBase<EventT>,
    initialSourceEventStream3: AudibleEventStreamVertexBase<EventT>,
) : StatelessEventStreamVertex<EventT>() {
    companion object {
        fun <EventT> fresh(
            uncheckedSourceEventStream1: EventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream1 = uncheckedSourceEventStream1.ensureFresh() as? AudibleEventStreamVertexBase<EventT>
                ?: return Merge2EventStreamVertex.fresh(
                    uncheckedSourceEventStream1 = uncheckedSourceEventStream2,
                    uncheckedSourceEventStream2 = uncheckedSourceEventStream3,
                )

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                uncheckedSourceEventStream2 = uncheckedSourceEventStream2,
                uncheckedSourceEventStream3 = uncheckedSourceEventStream3,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream2 = uncheckedSourceEventStream2.ensureFresh() as? AudibleEventStreamVertexBase<EventT>
                ?: return Merge2EventStreamVertex.fresh(
                    freshSourceEventStream1 = freshSourceEventStream1,
                    uncheckedSourceEventStream2 = uncheckedSourceEventStream3,
                )

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                freshSourceEventStream2 = freshSourceEventStream2,
                uncheckedSourceEventStream3 = uncheckedSourceEventStream3,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
            freshSourceEventStream2: AudibleEventStreamVertexBase<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream3 = uncheckedSourceEventStream3.ensureFresh() as? AudibleEventStreamVertexBase<EventT>
                ?: return Merge2EventStreamVertex.fresh(
                    freshSourceEventStream1 = freshSourceEventStream1,
                    freshSourceEventStream2 = freshSourceEventStream2,
                )

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                freshSourceEventStream2 = freshSourceEventStream2,
                freshSourceEventStream3 = freshSourceEventStream3,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
            freshSourceEventStream2: AudibleEventStreamVertexBase<EventT>,
            freshSourceEventStream3: AudibleEventStreamVertexBase<EventT>,
        ): Merge3EventStreamVertex<EventT> = Merge3EventStreamVertex(
            initialSourceEventStream1 = freshSourceEventStream1,
            initialSourceEventStream2 = freshSourceEventStream2,
            initialSourceEventStream3 = freshSourceEventStream3,
        )
    }

    private var sourceEventStream1: EventStreamVertex<EventT> = initialSourceEventStream1

    private var sourceEventStream2: EventStreamVertex<EventT> = initialSourceEventStream2

    private var sourceEventStream3: EventStreamVertex<EventT> = initialSourceEventStream3

    private val sourceListener1 = object : Listener<EventT> {
        override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            propagateEvent(
                propagationContext = propagationContext,
                event = event,
            )
        }

        override fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream1 = targetEventStream

            terminateIfAppropriate()
        }
    }

    private val sourceListener2 = object : Listener<EventT> {
        override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            propagateEvent(
                propagationContext = propagationContext,
                event = event,
            )
        }

        override fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream2 = targetEventStream

            terminateIfAppropriate()
        }
    }


    private val sourceListener3 = object : Listener<EventT> {
        override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            propagateEvent(
                propagationContext = propagationContext,
                event = event,
            )
        }

        override fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream3 = targetEventStream

            terminateIfAppropriate()
        }
    }

    private fun terminateIfAppropriate() {
        val sourceEventStream1 = this.sourceEventStream1
        val sourceEventStream2 = this.sourceEventStream2
        val sourceEventStream3 = this.sourceEventStream3

        if (sourceEventStream1 is SilentEventStreamVertex && sourceEventStream2 is SilentEventStreamVertex && sourceEventStream3 is SilentEventStreamVertex) {
            terminate()
        }
    }

    override fun refresh(): EventStreamVertex<EventT> {
        val freshSourceEventStream1 = sourceEventStream1.ensureFresh() as? AudibleEventStreamVertexBase<EventT>
            ?: return Merge2EventStreamVertex.fresh(
                uncheckedSourceEventStream1 = sourceEventStream2,
                uncheckedSourceEventStream2 = sourceEventStream3,
            ).also {
                dispose()
            }

        val freshSourceEventStream2 = sourceEventStream2.ensureFresh() as? AudibleEventStreamVertexBase<EventT>
            ?: return Merge2EventStreamVertex.fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                uncheckedSourceEventStream2 = sourceEventStream3,
            ).also {
                dispose()
            }

        val freshSourceEventStream3 = sourceEventStream3.ensureFresh() as? AudibleEventStreamVertexBase<EventT>
            ?: return Merge2EventStreamVertex.fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                freshSourceEventStream2 = freshSourceEventStream2,
            ).also {
                dispose()
            }

        sourceEventStream1 = freshSourceEventStream1
        sourceEventStream2 = freshSourceEventStream2
        sourceEventStream3 = freshSourceEventStream3

        return this
    }

    override fun resume() {
        (sourceEventStream1 as? AudibleEventStreamVertexBase<EventT>)?.addListener(
            listener = this.sourceListener1,
        )

        (sourceEventStream2 as? AudibleEventStreamVertexBase<EventT>)?.addListener(
            listener = this.sourceListener2,
        )

        (sourceEventStream3 as? AudibleEventStreamVertexBase<EventT>)?.addListener(
            listener = this.sourceListener3,
        )
    }

    override fun pause() {
        (sourceEventStream1 as? AudibleEventStreamVertexBase<EventT>)?.removeListener(
            listener = this.sourceListener1,
        )

        (sourceEventStream2 as? AudibleEventStreamVertexBase<EventT>)?.removeListener(
            listener = this.sourceListener2,
        )

        (sourceEventStream3 as? AudibleEventStreamVertexBase<EventT>)?.removeListener(
            listener = this.sourceListener3,
        )
    }
}

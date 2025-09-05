package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Transaction

internal class Merge2EventStreamVertex<EventT> private constructor(
    initialSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
    initialSourceEventStream2: AudibleEventStreamVertexBase<EventT>,
) : StatelessEventStreamVertex<EventT>() {
    private var sourceEventStream1: EventStreamVertex<EventT> = initialSourceEventStream1
    private var sourceEventStream2: EventStreamVertex<EventT> = initialSourceEventStream2

    companion object {
        fun <EventT> fresh(
            uncheckedSourceEventStream1: EventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream1 =
                when (val freshSourceEventStream = uncheckedSourceEventStream1.ensureFresh()) {
                    is AudibleEventStreamVertexBase<EventT> -> freshSourceEventStream

                    SilentEventStreamVertex -> return uncheckedSourceEventStream2.ensureFresh()
                }

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                uncheckedSourceEventStream2 = uncheckedSourceEventStream2,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
        ): AudibleEventStreamVertexBase<EventT> {
            val freshSourceEventStream2 =
                when (val freshSourceEventStream = uncheckedSourceEventStream2.ensureFresh()) {
                    is AudibleEventStreamVertexBase<EventT> -> freshSourceEventStream

                    SilentEventStreamVertex -> return freshSourceEventStream1
                }

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                freshSourceEventStream2 = freshSourceEventStream2,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertexBase<EventT>,
            freshSourceEventStream2: AudibleEventStreamVertexBase<EventT>,
        ): Merge2EventStreamVertex<EventT> = Merge2EventStreamVertex(
            initialSourceEventStream1 = freshSourceEventStream1,
            initialSourceEventStream2 = freshSourceEventStream2,
        )
    }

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

    private fun terminateIfAppropriate() {
        val sourceEventStream1 = this.sourceEventStream1
        val sourceEventStream2 = this.sourceEventStream2

        if (sourceEventStream1 is SilentEventStreamVertex && sourceEventStream2 is SilentEventStreamVertex) {
            terminate()
        }
    }

    override fun refresh(): EventStreamVertex<EventT> {
        val freshSourceEventStream1 = when (val freshSourceEventStream = sourceEventStream1.ensureFresh()) {
            is AudibleEventStreamVertexBase<EventT> -> freshSourceEventStream

            SilentEventStreamVertex -> {
                dispose()

                return sourceEventStream2.ensureFresh()
            }
        }

        val freshSourceEventStream2 = when (val freshSourceEventStream = sourceEventStream2.ensureFresh()) {
            is AudibleEventStreamVertexBase<EventT> -> freshSourceEventStream

            SilentEventStreamVertex -> {
                dispose()

                return freshSourceEventStream1
            }
        }

        sourceEventStream1 = freshSourceEventStream1
        sourceEventStream2 = freshSourceEventStream2

        return this
    }

    override fun resume() {
        when (val sourceEventStream = this.sourceEventStream1) {
            is AudibleEventStreamVertexBase<EventT> -> sourceEventStream.addListener(
                listener = this.sourceListener1,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The first source event stream is already silent")
        }

        when (val sourceEventStream = this.sourceEventStream2) {
            is AudibleEventStreamVertexBase<EventT> -> sourceEventStream.addListener(
                listener = this.sourceListener2,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The second source event stream is already silent")
        }
    }

    override fun pause() {
        when (val sourceEventStream = this.sourceEventStream1) {
            is AudibleEventStreamVertexBase<EventT> -> sourceEventStream.removeListener(
                listener = this.sourceListener1,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The first source event stream is already silent")
        }

        when (val sourceEventStream = this.sourceEventStream2) {
            is AudibleEventStreamVertexBase<EventT> -> sourceEventStream.removeListener(
                listener = this.sourceListener2,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The second source event stream is already silent")
        }
    }
}

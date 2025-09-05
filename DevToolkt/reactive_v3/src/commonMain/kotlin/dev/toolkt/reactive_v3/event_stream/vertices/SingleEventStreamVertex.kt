package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Transaction

internal class SingleEventStreamVertex<EventT> private constructor(
    initialSourceEventStream: AudibleEventStreamVertex<EventT>,
) : AudibleEventStreamVertex<EventT>() {
    private var sourceEventStream: EventStreamVertex<EventT> = initialSourceEventStream

    companion object {
        fun <EventT> fresh(
            uncheckedSourceEventStream: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream = uncheckedSourceEventStream.ensureFresh() as? AudibleEventStreamVertex<EventT>
                ?: return SilentEventStreamVertex

            return fresh(
                freshSourceEventStream = freshSourceEventStream,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream: AudibleEventStreamVertex<EventT>,
        ): AudibleEventStreamVertex<EventT> = SingleEventStreamVertex(
            initialSourceEventStream = freshSourceEventStream,
        )
    }

    private val sourceListener = object : Listener<EventT> {
        override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            propagateEvent(
                propagationContext = propagationContext,
                event = event,
            )

            // TODO: Set some flag
        }

        override fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream = targetEventStream

            if (targetEventStream is SilentEventStreamVertex) {
                terminate()
            }
        }
    }

    override fun refresh(): EventStreamVertex<EventT> {
        val freshSourceEventStream =
            sourceEventStream.ensureFresh() as? AudibleEventStreamVertex<EventT> ?: return SilentEventStreamVertex

        sourceEventStream = freshSourceEventStream

        return this
    }

    override fun resume() {
        val dynamicEventStream = sourceEventStream as? AudibleEventStreamVertex<EventT>
            ?: throw IllegalStateException("Cannot resume a mapped event stream with a silent source")

        dynamicEventStream.addListener(
            listener = sourceListener,
        )
    }

    override fun pause() {
        (sourceEventStream as? AudibleEventStreamVertex<EventT>)?.removeListener(
            listener = sourceListener,
        )
    }
}

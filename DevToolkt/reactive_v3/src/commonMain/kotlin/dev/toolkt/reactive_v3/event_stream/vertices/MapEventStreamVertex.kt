package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Transaction

internal class MapEventStreamVertex<EventT, TransformedEventT> private constructor(
    initialSourceEventStream: AudibleEventStreamVertexBase<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : AudibleEventStreamVertex<TransformedEventT>() {
    private var sourceEventStream: EventStreamVertex<EventT> = initialSourceEventStream

    companion object {
        fun <EventT, TransformedEventT> fresh(
            uncheckedSourceEventStream: EventStreamVertex<EventT>,
            transform: (EventT) -> TransformedEventT,
        ): EventStreamVertex<TransformedEventT> {
            val freshSourceEventStream = uncheckedSourceEventStream.ensureFresh() as? AudibleEventStreamVertex<EventT>
                ?: return SilentEventStreamVertex

            return fresh(
                freshSourceEventStream = freshSourceEventStream,
                transform = transform,
            )
        }

        fun <EventT, TransformedEventT> fresh(
            freshSourceEventStream: AudibleEventStreamVertexBase<EventT>,
            transform: (EventT) -> TransformedEventT,
        ): AudibleEventStreamVertex<TransformedEventT> = MapEventStreamVertex(
            initialSourceEventStream = freshSourceEventStream,
            transform = transform,
        )
    }

    private val sourceListener = object : Listener<EventT> {
        override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            propagateEvent(
                propagationContext = propagationContext,
                event = transform(event),
            )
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

    override fun refresh(): EventStreamVertex<TransformedEventT> {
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

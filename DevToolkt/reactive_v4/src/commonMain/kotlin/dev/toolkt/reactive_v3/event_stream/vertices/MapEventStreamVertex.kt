package dev.toolkt.reactive_v4.event_stream.vertices

import dev.toolkt.reactive_v4.Transaction

internal class MapEventStreamVertex<EventT, TransformedEventT> private constructor(
    initialSourceEventStream: AudibleEventStreamVertex<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : StatelessEventStreamVertex<TransformedEventT>() {
    private var sourceEventStream: EventStreamVertex<EventT> = initialSourceEventStream

    companion object {
        fun <EventT, TransformedEventT> fresh(
            uncheckedSourceEventStream: EventStreamVertex<EventT>,
            transform: (EventT) -> TransformedEventT,
        ): EventStreamVertex<TransformedEventT> {
            val freshSourceEventStream = when (val freshEventStream = uncheckedSourceEventStream.ensureFresh()) {
                is AudibleEventStreamVertex -> freshEventStream

                SilentEventStreamVertex -> {
                    return SilentEventStreamVertex
                }
            }

            return fresh(
                freshSourceEventStream = freshSourceEventStream,
                transform = transform,
            )
        }

        fun <EventT, TransformedEventT> fresh(
            freshSourceEventStream: AudibleEventStreamVertex<EventT>,
            transform: (EventT) -> TransformedEventT,
        ): StatelessEventStreamVertex<TransformedEventT> = MapEventStreamVertex(
            initialSourceEventStream = freshSourceEventStream,
            transform = transform,
        )
    }

    private val sourceListener = object : Listener<EventT>() {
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
            rewiringContext: Transaction.RewiringContext,
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream = targetEventStream

            if (targetEventStream is SilentEventStreamVertex) {
                terminate(
                    rewiringContext = rewiringContext,
                )
            }
        }
    }

    override fun refresh(): EventStreamVertex<TransformedEventT> {
        val freshSourceEventStream = when (val freshEventStream = sourceEventStream.ensureFresh()) {
            is AudibleEventStreamVertex<EventT> -> freshEventStream

            SilentEventStreamVertex -> {
                dispose()

                return SilentEventStreamVertex
            }
        }

        sourceEventStream = freshSourceEventStream

        return this
    }

    override fun resume() {
        when (val sourceEventStream = this.sourceEventStream) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.addListener(
                listener = this.sourceListener,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The source event stream is already silent")
        }
    }

    override fun pause() {
        when (val sourceEventStream = this.sourceEventStream) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.removeListener(
                listener = this.sourceListener,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The source event stream is already silent")
        }
    }
}

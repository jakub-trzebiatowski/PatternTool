package dev.toolkt.reactive_v3.event_stream.vertices

internal class MapEventStreamVertex<EventT, TransformedEventT> private constructor(
    private var sourceEventStream: AudibleEventStreamVertex<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : AudibleEventStreamVertex<TransformedEventT>() {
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
            freshSourceEventStream: AudibleEventStreamVertex<EventT>,
            transform: (EventT) -> TransformedEventT,
        ): AudibleEventStreamVertex<TransformedEventT> = MapEventStreamVertex(
            sourceEventStream = freshSourceEventStream,
            transform = transform,
        )

    }

    override fun refresh(): EventStreamVertex<TransformedEventT> {
        val freshSourceEventStream =
            sourceEventStream.ensureFresh() as? AudibleEventStreamVertex<EventT> ?: return SilentEventStreamVertex

        sourceEventStream = freshSourceEventStream

        return this
    }
}

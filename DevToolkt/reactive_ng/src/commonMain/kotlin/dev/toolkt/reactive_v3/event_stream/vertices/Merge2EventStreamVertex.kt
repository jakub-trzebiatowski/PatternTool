package dev.toolkt.reactive_v3.event_stream.vertices

internal class Merge2EventStreamVertex<EventT> private constructor(
    private var sourceEventStream1: AudibleEventStreamVertex<EventT>,
    private var sourceEventStream2: AudibleEventStreamVertex<EventT>,
) : AudibleEventStreamVertex<EventT>() {
    companion object {
        fun <EventT> fresh(
            uncheckedSourceEventStream1: EventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream1 = uncheckedSourceEventStream1.ensureFresh() as? AudibleEventStreamVertex<EventT>
                ?: return uncheckedSourceEventStream2.ensureFresh()

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                uncheckedSourceEventStream2 = uncheckedSourceEventStream2,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
        ): AudibleEventStreamVertex<EventT> {
            val freshSourceEventStream2 = uncheckedSourceEventStream2.ensureFresh() as? AudibleEventStreamVertex<EventT>
                ?: return freshSourceEventStream1

            return fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                freshSourceEventStream2 = freshSourceEventStream2,
            )
        }

        fun <EventT> fresh(
            freshSourceEventStream1: AudibleEventStreamVertex<EventT>,
            freshSourceEventStream2: AudibleEventStreamVertex<EventT>,
        ): Merge2EventStreamVertex<EventT> = Merge2EventStreamVertex(
            sourceEventStream1 = freshSourceEventStream1,
            sourceEventStream2 = freshSourceEventStream2,
        )
    }

    override fun refresh(): EventStreamVertex<EventT> {
        val freshSourceEventStream1 = sourceEventStream1.ensureFresh() as? AudibleEventStreamVertex<EventT>
            ?: return sourceEventStream2.ensureFresh().also {
                dispose()
            }

        val freshSourceEventStream2 = sourceEventStream2.ensureFresh() as? AudibleEventStreamVertex<EventT>
            ?: return freshSourceEventStream1.also {
                dispose()
            }

        sourceEventStream1 = freshSourceEventStream1
        sourceEventStream2 = freshSourceEventStream2

        return this
    }
}

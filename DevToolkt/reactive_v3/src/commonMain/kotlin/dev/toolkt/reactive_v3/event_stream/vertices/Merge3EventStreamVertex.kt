package dev.toolkt.reactive_v3.event_stream.vertices

internal class Merge3EventStreamVertex<EventT> private constructor(
    private var sourceEventStream1: AudibleEventStreamVertex<EventT>,
    private var sourceEventStream2: AudibleEventStreamVertex<EventT>,
    private var sourceEventStream3: AudibleEventStreamVertex<EventT>,
) : AudibleEventStreamVertex<EventT>() {
    companion object {
        fun <EventT> fresh(
            uncheckedSourceEventStream1: EventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream1 = uncheckedSourceEventStream1.ensureFresh() as? AudibleEventStreamVertex<EventT>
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
            freshSourceEventStream1: AudibleEventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream2 = uncheckedSourceEventStream2.ensureFresh() as? AudibleEventStreamVertex<EventT>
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
            freshSourceEventStream1: AudibleEventStreamVertex<EventT>,
            freshSourceEventStream2: AudibleEventStreamVertex<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream3 = uncheckedSourceEventStream3.ensureFresh() as? AudibleEventStreamVertex<EventT>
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
            freshSourceEventStream1: AudibleEventStreamVertex<EventT>,
            freshSourceEventStream2: AudibleEventStreamVertex<EventT>,
            freshSourceEventStream3: AudibleEventStreamVertex<EventT>,
        ): Merge3EventStreamVertex<EventT> = Merge3EventStreamVertex(
            sourceEventStream1 = freshSourceEventStream1,
            sourceEventStream2 = freshSourceEventStream2,
            sourceEventStream3 = freshSourceEventStream3,
        )
    }

    override fun refresh(): EventStreamVertex<EventT> {
        val freshSourceEventStream1 = sourceEventStream1.ensureFresh() as? AudibleEventStreamVertex<EventT>
            ?: return Merge2EventStreamVertex.fresh(
                uncheckedSourceEventStream1 = sourceEventStream2,
                uncheckedSourceEventStream2 = sourceEventStream3,
            ).also {
                dispose()
            }

        val freshSourceEventStream2 = sourceEventStream2.ensureFresh() as? AudibleEventStreamVertex<EventT>
            ?: return Merge2EventStreamVertex.fresh(
                freshSourceEventStream1 = freshSourceEventStream1,
                uncheckedSourceEventStream2 = sourceEventStream3,
            ).also {
                dispose()
            }

        val freshSourceEventStream3 = sourceEventStream3.ensureFresh() as? AudibleEventStreamVertex<EventT>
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
}

package dev.toolkt.reactive_v4.event_stream.vertices

import dev.toolkt.reactive_v4.Transaction

internal class Merge3EventStreamVertex<EventT> private constructor(
    initialSourceEventStream1: AudibleEventStreamVertex<EventT>,
    initialSourceEventStream2: AudibleEventStreamVertex<EventT>,
    initialSourceEventStream3: AudibleEventStreamVertex<EventT>,
) : StatelessEventStreamVertex<EventT>() {
    companion object {
        fun <EventT> fresh(
            uncheckedSourceEventStream1: EventStreamVertex<EventT>,
            uncheckedSourceEventStream2: EventStreamVertex<EventT>,
            uncheckedSourceEventStream3: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream1 =
                when (val freshSourceEventStream = uncheckedSourceEventStream1.ensureFresh()) {
                    is AudibleEventStreamVertex<EventT> -> freshSourceEventStream

                    SilentEventStreamVertex -> return Merge2EventStreamVertex.fresh(
                        uncheckedSourceEventStream1 = uncheckedSourceEventStream2,
                        uncheckedSourceEventStream2 = uncheckedSourceEventStream3,
                    )
                }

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
            val freshSourceEventStream2 =
                when (val freshSourceEventStream = uncheckedSourceEventStream2.ensureFresh()) {
                    is AudibleEventStreamVertex<EventT> -> freshSourceEventStream

                    SilentEventStreamVertex -> return Merge2EventStreamVertex.fresh(
                        freshSourceEventStream1 = freshSourceEventStream1,
                        uncheckedSourceEventStream2 = uncheckedSourceEventStream3,
                    )
                }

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
            val freshSourceEventStream3 =
                when (val freshSourceEventStream = uncheckedSourceEventStream3.ensureFresh()) {
                    is AudibleEventStreamVertex<EventT> -> freshSourceEventStream

                    SilentEventStreamVertex -> return Merge2EventStreamVertex.fresh(
                        freshSourceEventStream1 = freshSourceEventStream1,
                        freshSourceEventStream2 = freshSourceEventStream2,
                    )
                }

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
            initialSourceEventStream1 = freshSourceEventStream1,
            initialSourceEventStream2 = freshSourceEventStream2,
            initialSourceEventStream3 = freshSourceEventStream3,
        )
    }

    private var sourceEventStream1: EventStreamVertex<EventT> = initialSourceEventStream1

    private var sourceEventStream2: EventStreamVertex<EventT> = initialSourceEventStream2

    private var sourceEventStream3: EventStreamVertex<EventT> = initialSourceEventStream3

    private val sourceListener1 = object : Listener<EventT>() {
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
            rewiringContext: Transaction.RewiringContext,
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream1 = targetEventStream

            terminateIfAppropriate(
                rewiringContext = rewiringContext
            )
        }
    }

    private val sourceListener2 = object : Listener<EventT>() {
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
            rewiringContext: Transaction.RewiringContext,
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream2 = targetEventStream

            terminateIfAppropriate(
                rewiringContext = rewiringContext
            )
        }
    }


    private val sourceListener3 = object : Listener<EventT>() {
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
            rewiringContext: Transaction.RewiringContext,
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            sourceEventStream3 = targetEventStream

            terminateIfAppropriate(
                rewiringContext = rewiringContext
            )
        }
    }

    private fun terminateIfAppropriate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val sourceEventStream1 = this.sourceEventStream1
        val sourceEventStream2 = this.sourceEventStream2
        val sourceEventStream3 = this.sourceEventStream3

        if (sourceEventStream1 is SilentEventStreamVertex && sourceEventStream2 is SilentEventStreamVertex && sourceEventStream3 is SilentEventStreamVertex) {
            terminate(
                rewiringContext = rewiringContext,
            )
        }
    }

    override fun refresh(): EventStreamVertex<EventT> {
        val freshSourceEventStream1 = when (val freshSourceEventStream = sourceEventStream1.ensureFresh()) {
            is AudibleEventStreamVertex<EventT> -> freshSourceEventStream

            SilentEventStreamVertex -> {
                dispose()

                return Merge2EventStreamVertex.fresh(
                    uncheckedSourceEventStream1 = sourceEventStream2,
                    uncheckedSourceEventStream2 = sourceEventStream3,
                )
            }
        }

        val freshSourceEventStream2 = when (val freshSourceEventStream = sourceEventStream2.ensureFresh()) {
            is AudibleEventStreamVertex<EventT> -> freshSourceEventStream

            SilentEventStreamVertex -> {
                dispose()

                return Merge2EventStreamVertex.fresh(
                    freshSourceEventStream1 = freshSourceEventStream1,
                    uncheckedSourceEventStream2 = sourceEventStream3,
                )
            }
        }

        val freshSourceEventStream3 = when (val freshSourceEventStream = sourceEventStream3.ensureFresh()) {
            is AudibleEventStreamVertex<EventT> -> freshSourceEventStream

            SilentEventStreamVertex -> {
                dispose()

                return Merge2EventStreamVertex.fresh(
                    freshSourceEventStream1 = freshSourceEventStream1,
                    freshSourceEventStream2 = freshSourceEventStream2,
                )
            }
        }

        sourceEventStream1 = freshSourceEventStream1
        sourceEventStream2 = freshSourceEventStream2
        sourceEventStream3 = freshSourceEventStream3

        return this
    }

    override fun resume() {
        when (val sourceEventStream = this.sourceEventStream1) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.addListener(
                listener = this.sourceListener1,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The first source event stream is already silent")
        }

        when (val sourceEventStream = this.sourceEventStream2) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.addListener(
                listener = this.sourceListener2,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The second source event stream is already silent")
        }

        when (val sourceEventStream = this.sourceEventStream3) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.addListener(
                listener = this.sourceListener3,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The third source event stream is already silent")
        }
    }

    override fun pause() {
        when (val sourceEventStream = this.sourceEventStream1) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.removeListener(
                listener = this.sourceListener1,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The first source event stream is already silent")
        }

        when (val sourceEventStream = this.sourceEventStream2) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.removeListener(
                listener = this.sourceListener2,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The second source event stream is already silent")
        }

        when (val sourceEventStream = this.sourceEventStream3) {
            is AudibleEventStreamVertex<EventT> -> sourceEventStream.removeListener(
                listener = this.sourceListener3,
            )

            SilentEventStreamVertex -> throw IllegalStateException("The third source event stream is already silent")
        }
    }
}
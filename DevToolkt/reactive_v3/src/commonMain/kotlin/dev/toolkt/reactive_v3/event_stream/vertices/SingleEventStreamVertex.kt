package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.globalFinalizationRegistry

internal class SingleEventStreamVertex<EventT> private constructor(
    initialSourceEventStreamBox: SourceEventStreamBox<EventT>,
) : AudibleEventStreamVertex<EventT>() {
    private class SourceEventStreamBox<ValueT>(
        var sourceEventStream: EventStreamVertex<ValueT>,
    )

    private var sourceEventStreamBox: SourceEventStreamBox<EventT>? = initialSourceEventStreamBox

    private val sourceEventStream: EventStreamVertex<EventT>?
        get() = sourceEventStreamBox?.sourceEventStream

    companion object {
        fun <EventT> fresh(
            propagationContext: Transaction.PropagationContext,
            uncheckedSourceEventStream: EventStreamVertex<EventT>,
        ): EventStreamVertex<EventT> {
            val freshSourceEventStream = when (val freshEventStream = uncheckedSourceEventStream.ensureFresh()) {
                is AudibleEventStreamVertex<EventT> -> freshEventStream

                SilentEventStreamVertex -> {
                    return SilentEventStreamVertex
                }
            }

            return construct(
                propagationContext = propagationContext,
                initialSourceEventStream = freshSourceEventStream,
            )
        }

        fun <EventT> construct(
            propagationContext: Transaction.PropagationContext,
            initialSourceEventStream: AudibleEventStreamVertex<EventT>,
        ): SingleEventStreamVertex<EventT> {
            val sourceEventStreamBox: SourceEventStreamBox<EventT> = SourceEventStreamBox(
                sourceEventStream = initialSourceEventStream,
            )

            return SingleEventStreamVertex(
                initialSourceEventStreamBox = sourceEventStreamBox,
            ).apply {
                val self = this

                val sourceWeakListener = object : WeakListener<SingleEventStreamVertex<EventT>, EventT>(
                    target = self,
                ) {
                    override fun handleEventWeak(
                        propagationContext: Transaction.PropagationContext,
                        target: SingleEventStreamVertex<EventT>?,
                        event: EventT,
                    ) {
                        val self = target

                        self?.propagateEvent(
                            propagationContext = propagationContext,
                            event = event,
                        )

                        propagationContext.enqueueRewiring { rewiringContext ->
                            when (val sourceEventStream = sourceEventStreamBox.sourceEventStream) {
                                is AudibleEventStreamVertex -> {
                                    sourceEventStream.removeListener(
                                        listener = this,
                                    )
                                }

                                SilentEventStreamVertex -> {
                                    throw IllegalStateException("The source event stream is already silent")
                                }
                            }

                            terminate(
                                rewiringContext = rewiringContext,
                            )
                        }
                    }

                    override fun handleRedirectionWeak(
                        rewiringContext: Transaction.RewiringContext,
                        target: SingleEventStreamVertex<EventT>?,
                        targetEventStream: EventStreamVertex<EventT>,
                    ) {
                        val self = target

                        sourceEventStreamBox.sourceEventStream = targetEventStream

                        if (targetEventStream is SilentEventStreamVertex) {
                            self?.terminate(
                                rewiringContext = rewiringContext,
                            )
                        }
                    }
                }

                propagationContext.enqueueRewiring { rewiringContext ->
                    initialSourceEventStream.addListener(
                        listener = sourceWeakListener,
                    )

                    // TODO: Unregister when terminated?
                    val cleanable = globalFinalizationRegistry.register(
                        target = this,
                    ) {
                        // Do we need a full-blown transaction? Can rewiring cause observable mutations / follow-ups?
                        Transaction.propagate { propagationContext ->
                            propagationContext.enqueueRewiring { rewiringContext ->
                                when (val sourceEventStream = sourceEventStreamBox.sourceEventStream) {
                                    is AudibleEventStreamVertex -> {
                                        sourceEventStream.removeListener(
                                            listener = sourceWeakListener,
                                        )
                                    }

                                    SilentEventStreamVertex -> {
                                        throw IllegalStateException("The source event stream is already silent")
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    override fun onFirstListenerAdded() {
    }

    override fun onLastListenerRemoved() {
    }

    override fun ensureFresh(): EventStreamVertex<EventT> = when (sourceEventStream) {
        null, SilentEventStreamVertex -> SilentEventStreamVertex

        is AudibleEventStreamVertex -> this
    }
}

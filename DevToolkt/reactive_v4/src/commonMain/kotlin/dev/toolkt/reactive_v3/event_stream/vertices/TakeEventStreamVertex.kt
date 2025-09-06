package dev.toolkt.reactive_v4.event_stream.vertices

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.globalFinalizationRegistry

internal class TakeEventStreamVertex<EventT> private constructor(
    private val boxedState: BoxedState<EventT>,
) : AudibleEventStreamVertex<EventT>() {
    private class BoxedState<ValueT>(
        var sourceEventStream: EventStreamVertex<ValueT>,
        var remainingCount: Int,
    )

    private val sourceEventStream: EventStreamVertex<EventT>?
        get() = boxedState.sourceEventStream

    companion object {
        fun <EventT> fresh(
            propagationContext: Transaction.PropagationContext,
            uncheckedSourceEventStream: EventStreamVertex<EventT>,
            totalCount: Int,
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
                totalCount = totalCount,
            )
        }

        fun <EventT> construct(
            propagationContext: Transaction.PropagationContext,
            initialSourceEventStream: AudibleEventStreamVertex<EventT>,
            totalCount: Int,
        ): TakeEventStreamVertex<EventT> {
            val boxedState: BoxedState<EventT> = BoxedState(
                sourceEventStream = initialSourceEventStream,
                remainingCount = totalCount,
            )

            return TakeEventStreamVertex(
                boxedState = boxedState,
            ).apply {
                val self = this

                val sourceWeakListener = object : WeakListener<TakeEventStreamVertex<EventT>, EventT>(
                    target = self,
                ) {
                    override fun handleEventWeak(
                        propagationContext: Transaction.PropagationContext,
                        target: TakeEventStreamVertex<EventT>?,
                        event: EventT,
                    ) {
                        if (boxedState.remainingCount <= 0) {
                            throw IllegalStateException("Received more events than expected")
                        }

                        val self = target

                        self?.propagateEvent(
                            propagationContext = propagationContext,
                            event = event,
                        )

                        if (boxedState.remainingCount == 1) {
                            propagationContext.enqueueRewiring {
                                when (val sourceEventStream = boxedState.sourceEventStream) {
                                    is AudibleEventStreamVertex -> {
                                        sourceEventStream.removeListener(
                                            listener = this,
                                        )
                                    }

                                    SilentEventStreamVertex -> {
                                        throw IllegalStateException("The source event stream is already silent")
                                    }
                                }
                            }
                        }

                        propagationContext.enqueueMutation {
                            --boxedState.remainingCount
                        }
                    }

                    override fun handleRedirectionWeak(
                        rewiringContext: Transaction.RewiringContext,
                        target: TakeEventStreamVertex<EventT>?,
                        targetEventStream: EventStreamVertex<EventT>,
                    ) {
                        val self = target

                        boxedState.sourceEventStream = targetEventStream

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
                                when (val sourceEventStream = boxedState.sourceEventStream) {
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

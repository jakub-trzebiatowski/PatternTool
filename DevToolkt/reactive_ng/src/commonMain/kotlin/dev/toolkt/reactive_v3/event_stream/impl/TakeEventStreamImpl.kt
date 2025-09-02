package dev.toolkt.reactive_v3.event_stream.impl

import dev.toolkt.reactive_v3.Transaction

internal class TakeEventStreamImpl<EventT>(
    initialOccurrenceCount: Int,
) : StatefulEventStreamImpl<EventT>() {
    private class ConstructorImpl<EventT>(
        private val totalOccurrenceCount: Int,
    ) : Constructor<TakeEventStreamImpl<EventT>> {
        override fun construct(): TakeEventStreamImpl<EventT> = TakeEventStreamImpl(
            initialOccurrenceCount = totalOccurrenceCount,
        )
    }

    companion object {
        fun <EventT> instantiate(
            propagationContext: Transaction.PropagationContext,
            sourceEventStream: EventStreamImpl<EventT>,
            totalOccurrenceCount: Int,
        ): TakeEventStreamImpl<EventT> {
            if (totalOccurrenceCount < 1) {
                throw IllegalArgumentException("totalOccurrenceCount must be at least 1")
            }

            return instantiate<TakeEventStreamImpl<EventT>>(
                constructor = ConstructorImpl(
                    totalOccurrenceCount = totalOccurrenceCount,
                ),
                propagationContext = propagationContext,
            ) { rewiringContext, self ->
                sourceEventStream.subscribe(
                    rewiringContext = rewiringContext,
                    subscriber = object : Subscriber<EventT>() {
                        override fun handleEvent(
                            propagationContext: Transaction.PropagationContext,
                            eventOccurrence: EventOccurrence<EventT>?,
                            isTerminating: Boolean,
                        ) {
                            val actualEventOccurrence = eventOccurrence ?: return

                            if (self.remainingOccurrenceCount <= 0) {
                                throw IllegalStateException("Received more events than expected")
                            }

                            self.notifySubscribers(
                                propagationContext = propagationContext,
                                eventOccurrence = actualEventOccurrence,
                                isTerminating = self.remainingOccurrenceCount == 1,
                            )

                            propagationContext.enqueueMutation {
                                --self.remainingOccurrenceCount
                            }
                        }
                    },
                )
            }
        }
    }

    private var remainingOccurrenceCount: Int = initialOccurrenceCount
}

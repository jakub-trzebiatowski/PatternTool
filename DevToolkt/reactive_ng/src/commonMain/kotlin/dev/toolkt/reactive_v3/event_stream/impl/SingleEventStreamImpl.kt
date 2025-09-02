package dev.toolkt.reactive_v3.event_stream.impl

import dev.toolkt.reactive_v3.Transaction

internal class SingleEventStreamImpl<EventT>() : StatefulEventStreamImpl<EventT>() {
    private class ConstructorImpl<EventT> : Constructor<SingleEventStreamImpl<EventT>> {
        override fun construct(): SingleEventStreamImpl<EventT> = SingleEventStreamImpl()
    }

    companion object {
        fun <EventT> instantiate(
            propagationContext: Transaction.PropagationContext,
            sourceEventStream: EventStreamImpl<EventT>,
        ): SingleEventStreamImpl<EventT> = StatefulEventStreamImpl.instantiate(
            constructor = ConstructorImpl(),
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

                        self.notifySubscribers(
                            propagationContext = propagationContext,
                            eventOccurrence = actualEventOccurrence,
                            isTerminating = true,
                        )
                    }
                },
            )
        }
    }
}

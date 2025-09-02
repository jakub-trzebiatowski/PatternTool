package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.ExternalEventSource
import dev.toolkt.reactive_v2.Transaction

internal class ExternalEventStreamImpl<EventT> private constructor(
    externalSource: ExternalEventSource<EventT>,
) : EventStreamImpl<EventT>() {
    companion object {
        fun <EventT> bind(
            externalSource: ExternalEventSource<EventT>,
        ): ExternalEventStreamImpl<EventT> = ExternalEventStreamImpl(
            externalSource = externalSource,
        )
    }

    private val eventHandleRegistrar = externalSource.bind(
        handler = object : ExternalEventSource.EventHandler<EventT> {
            override fun handleExternalEvent(
                event: EventT,
            ) {
                Transaction.propagate { propagationContext ->
                    notifySubscribers(
                        propagationContext = propagationContext,
                        eventOccurrence = EventOccurrence(
                            event = event,
                        ),
                        isTerminating = false,
                    )
                }
            }
        },
    )

    override fun resolve(): EventStreamImpl<EventT> {
        TODO("Not yet implemented")
    }

    override val isTerminated: Boolean
        get() = false

    override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        eventHandleRegistrar.register()
    }

    override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        eventHandleRegistrar.unregister()
    }
}

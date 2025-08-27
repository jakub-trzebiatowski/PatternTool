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
            externalSource,
        )
    }

    private val registrar = externalSource.bind(
        handler = object : ExternalEventSource.EventHandler<EventT> {
            override fun handleExternalEvent(
                event: EventT,
            ) {
                Transaction.propagate { propagationContext ->
                    notifySubscribers(
                        propagationContext = propagationContext,
                        event = event,
                    )
                }
            }
        },
    )

    override fun onFirstSubscriberAdded(context: Transaction.RewiringContext) {
        registrar.register()
    }

    override fun onLastSubscriberRemoved(context: Transaction.RewiringContext) {
        registrar.unregister()
    }
}

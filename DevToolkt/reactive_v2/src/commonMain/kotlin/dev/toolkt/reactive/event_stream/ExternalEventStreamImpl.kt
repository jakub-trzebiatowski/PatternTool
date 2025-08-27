package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.ExternalEventSource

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
                notifySubscribers(
                    event = event,
                )
            }
        },
    )

    override fun onFirstSubscriberAdded() {
        registrar.register()
    }

    override fun onLastSubscriberRemoved() {
        registrar.unregister()
    }
}

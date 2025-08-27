package dev.toolkt.reactive_v2.event_stream.test_utils

import dev.toolkt.reactive_v2.ExternalEventSource

class EventDistributor<EventT> : ExternalEventSource<EventT> {
    private val handlers = mutableSetOf<ExternalEventSource.EventHandler<EventT>>()

    override fun bind(
        handler: ExternalEventSource.EventHandler<EventT>,
    ): ExternalEventSource.ExternalRegistrar = object : ExternalEventSource.ExternalRegistrar {
        override fun register() {
            val wasAdded = handlers.add(handler)

            if (!wasAdded) {
                throw IllegalStateException("Handler is already registered")
            }
        }

        override fun unregister() {
            val wasRemoved = handlers.remove(handler)

            if (!wasRemoved) {
                throw IllegalStateException("Handler was already removed (or never added)")
            }
        }
    }

    fun distribute(
        event: EventT,
    ) {
        handlers.forEach {
            it.handleExternalEvent(event = event)
        }
    }
}

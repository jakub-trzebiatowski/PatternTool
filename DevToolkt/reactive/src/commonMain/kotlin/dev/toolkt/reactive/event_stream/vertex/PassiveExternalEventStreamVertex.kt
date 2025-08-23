package dev.toolkt.reactive.event_stream.vertex

import dev.toolkt.reactive.Subscription
import dev.toolkt.reactive.event_stream.EventStream

internal class PassiveExternalEventStreamVertex<EventT>(
    observeExternally: (EventStream.Controller<EventT>) -> EventStream.ExternalObserver,
) : PassiveEventStreamVertex<EventT>() {
    private val externalObserver = observeExternally(controller)

    override fun observe(): Subscription {
        externalObserver.register()

        return object : Subscription {
            override fun cancel() {
                externalObserver.unregister()
            }
        }
    }
}

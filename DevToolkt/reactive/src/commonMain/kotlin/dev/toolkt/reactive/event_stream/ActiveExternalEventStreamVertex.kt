package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.Subscription
import dev.toolkt.reactive.effect.Transaction
import dev.toolkt.reactive.event_stream.vertex.ActiveEventStreamVertex

internal class ActiveExternalEventStreamVertex<EventT> private constructor() : ActiveEventStreamVertex<EventT>() {
    companion object {
        /**
         * Start the external stream, building an event stream vertex.
         *
         * This method should be called during the propagation phase.
         */
        fun <EventT> start(
            transaction: Transaction,
            startExternally: (EventStream.Controller<EventT>) -> EventStream.ExternalSubscription,
        ): Pair<ActiveExternalEventStreamVertex<EventT>, Subscription> =
            ActiveExternalEventStreamVertex<EventT>().let { self ->
                Pair(
                    self,
                    object : Subscription {
                        private var externalSubscription: EventStream.ExternalSubscription? = null

                        init {
                            transaction.enqueueMutation {
                                // Initialize the external subscription, starting the external event source
                                externalSubscription = startExternally(self.controller)
                            }
                        }

                        override fun cancel() {
                            val externalSubscription = this.externalSubscription
                                ?: throw IllegalStateException("External subscription was not initialized")

                            externalSubscription.stop()

                            this.externalSubscription = null
                        }
                    },
                )
            }
    }
}

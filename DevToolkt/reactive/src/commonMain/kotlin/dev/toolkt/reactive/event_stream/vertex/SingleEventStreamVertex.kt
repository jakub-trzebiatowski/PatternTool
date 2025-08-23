package dev.toolkt.reactive.event_stream.vertex

import dev.toolkt.reactive.Listener
import dev.toolkt.reactive.effect.Transaction
import dev.toolkt.reactive.event_stream.EventStream
import dev.toolkt.reactive.event_stream.TargetingListener
import dev.toolkt.reactive.event_stream.listenWeak

internal class SingleEventStreamVertex<EventT> private constructor() : ActiveEventStreamVertex<EventT>() {
    companion object {
        fun <EventT> construct(
            transaction: Transaction,
            source: EventStream<EventT>,
        ): SingleEventStreamVertex<EventT> = SingleEventStreamVertex<EventT>().apply {
            transaction.enqueueMutation {
                source.listenWeak(
                    target = this@apply,
                    listener = object : TargetingListener<SingleEventStreamVertex<EventT>, EventT> {
                        override fun handle(
                            transaction: Transaction,
                            target: SingleEventStreamVertex<EventT>,
                            event: EventT,
                        ): Listener.Conclusion {
                            val self = target

                            if (self.wasEmitted) {
                                // Abortion failed (?)
                                throw AssertionError("The single event was already emitted")
                            }

                            self.notify(
                                transaction = transaction,
                                event = event,
                            )

                            // Thought: How does this handle diamond-shaped event stream chains?
                            self.wasEmitted = true

                            // TODO: Add relevant tests and re-implement termination/abortion
//                            self.abort()

                            return Listener.Conclusion.StopListening
                        }
                    },
                )
            }
        }
    }

    private var wasEmitted = false
}

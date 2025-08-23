package dev.toolkt.reactive.event_stream.vertex

import dev.toolkt.reactive.Listener.Conclusion
import dev.toolkt.reactive.effect.Transaction
import dev.toolkt.reactive.event_stream.EventStream
import dev.toolkt.reactive.event_stream.TargetingListener
import dev.toolkt.reactive.event_stream.listenWeak

internal class TakeUntilNullEventStreamVertex<EventT : Any> : ActiveEventStreamVertex<EventT>() {
    companion object {
        fun <EventT : Any> construct(
            transaction: Transaction,
            source: EventStream<EventT?>,
        ): TakeUntilNullEventStreamVertex<EventT> = TakeUntilNullEventStreamVertex<EventT>().apply {
            transaction.enqueueMutation {
                source.listenWeak(
                    target = this@apply,
                    listener = object : TargetingListener<TakeUntilNullEventStreamVertex<EventT>, EventT?> {
                        override fun handle(
                            transaction: Transaction,
                            target: TakeUntilNullEventStreamVertex<EventT>,
                            event: EventT?,
                        ): Conclusion {
                            val self = target

                            when (event) {
                                null -> {
                                    // TODO: Add relevant tests and re-implement termination/abortion
//                                    self.abort()
                                    return Conclusion.StopListening
                                }

                                else -> {
                                    self.notify(
                                        transaction = transaction,
                                        event = event,
                                    )
                                    return Conclusion.KeepListening
                                }
                            }
                        }
                    },
                )
            }
        }
    }
}
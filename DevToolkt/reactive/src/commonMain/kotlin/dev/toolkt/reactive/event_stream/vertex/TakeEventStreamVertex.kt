package dev.toolkt.reactive.event_stream.vertex

import dev.toolkt.reactive.Listener
import dev.toolkt.reactive.Listener.Conclusion
import dev.toolkt.reactive.effect.Transaction
import dev.toolkt.reactive.event_stream.EventStream
import dev.toolkt.reactive.event_stream.TargetingListener
import dev.toolkt.reactive.event_stream.listenWeak

internal class TakeEventStreamVertex<EventT> private constructor(
    private var remainingCount: Int,
) : ActiveEventStreamVertex<EventT>() {
    companion object {
        fun <EventT> construct(
            transaction: Transaction,
            source: EventStream<EventT>,
            count: Int,
        ): TakeEventStreamVertex<EventT> = TakeEventStreamVertex<EventT>(
            remainingCount = count,
        ).apply {
            transaction.enqueueMutation {
                source.listenWeak(
                    target = this@apply,
                    listener = object : TargetingListener<TakeEventStreamVertex<EventT>, EventT> {
                        override fun handle(
                            transaction: Transaction,
                            target: TakeEventStreamVertex<EventT>,
                            event: EventT,
                        ): Conclusion {
                            val self = target
                            val oldRemainingCount = self.remainingCount

                            if (oldRemainingCount <= 0) {
                                throw AssertionError("No more remaining events to take")
                            }

                            val newRemainingCount = oldRemainingCount - 1
                            self.remainingCount = newRemainingCount

                            self.notify(
                                transaction = transaction,
                                event = event,
                            )

                            return if (newRemainingCount == 0) {
                                // TODO: Add relevant tests and re-implement termination/abortion
//                                self.abort()
                                Listener.Conclusion.StopListening
                            } else {
                                Listener.Conclusion.KeepListening
                            }
                        }
                    },
                )
            }
        }
    }
}

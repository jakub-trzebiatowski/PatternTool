package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal class MergeEventStreamImpl<EventT>(
    sourceEventStream1: EventStreamImpl<EventT>,
    sourceEventStream2: EventStreamImpl<EventT>,
) : StatelessEventStreamImplAlt<
        /* EventT = */ EventT,
        /* DependencyBundleT = */ MergeEventStreamImpl.DependencyBundle<EventT>,
        >(
    initialDependencyBundle = DependencyBundle(
        sourceEventStream1 = sourceEventStream1,
        sourceEventStream2 = sourceEventStream2,
    ),
) {
    data class DependencyBundle<EventT>(
        val sourceEventStream1: EventStreamImpl<EventT>,
        val sourceEventStream2: EventStreamImpl<EventT>,
    )

    override fun startNotifying(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<EventT>,
    ): NotificationProcess<DependencyBundle<EventT>> = object : NotificationProcess<DependencyBundle<EventT>> {
        private val sourceEventStreamSubscription1: ManagedSubscription<EventT> =
            dependencyBundle.sourceEventStream1.subscribe(
                rewiringContext = rewiringContext,
                subscriber = object : Subscriber<EventT>() {
                    override fun handleEvent(
                        propagationContext: Transaction.PropagationContext,
                        eventOccurrence: EventOccurrence<EventT>?,
                        isTerminating: Boolean,
                    ) {
                        notifySubscribers(
                            propagationContext = propagationContext,
                            eventOccurrence = eventOccurrence,
                            isTerminating = false,
                        )

                        if (isTerminating) {
                            propagationContext.enqueueRewiring { rewiringContext ->
                                divertTo(
                                    rewiringContext = rewiringContext,
                                    successorEventStream = sourceEventStreamSubscription2.linkedOrigin,
                                )

                                sourceEventStreamSubscription1.unsubscribe(
                                    rewiringContext = rewiringContext,
                                )
                            }
                        }
                    }
                },
            )

        private val sourceEventStreamSubscription2: ManagedSubscription<EventT> =
            dependencyBundle.sourceEventStream2.subscribe(
                rewiringContext = rewiringContext,
                subscriber = object : Subscriber<EventT>() {
                    override fun handleEvent(
                        propagationContext: Transaction.PropagationContext,
                        eventOccurrence: EventOccurrence<EventT>?,
                        isTerminating: Boolean,
                    ) {
                        notifySubscribers(
                            propagationContext = propagationContext,
                            eventOccurrence = eventOccurrence,
                            isTerminating = false,
                        )

                        if (isTerminating) {
                            propagationContext.enqueueRewiring { rewiringContext ->
                                divertTo(
                                    rewiringContext = rewiringContext,
                                    successorEventStream = sourceEventStreamSubscription1.linkedOrigin,
                                )

                                sourceEventStreamSubscription2.unsubscribe(
                                    rewiringContext = rewiringContext,
                                )
                            }
                        }
                    }
                },
            )

        override fun stopNotifying(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundle<EventT> {
            val sourceEventStream1 = sourceEventStreamSubscription1.unsubscribe(
                rewiringContext = rewiringContext,
            )

            val sourceEventStream2 = sourceEventStreamSubscription2.unsubscribe(
                rewiringContext = rewiringContext,
            )

            return DependencyBundle(
                sourceEventStream1 = sourceEventStream1,
                sourceEventStream2 = sourceEventStream2,
            )
        }
    }
}

package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal class MapEventStreamImplAlt<EventT, TransformedEventT>(
    sourceEventStream: EventStreamImpl<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : StatelessEventStreamImplAlt<
        /* EventT = */ TransformedEventT,
        /* DependencyBundleT = */ MapEventStreamImplAlt.DependencyBundle<EventT>,
        >(
    initialDependencyBundle = DependencyBundle(
        sourceEventStream = sourceEventStream,
    ),
) {
    @JvmInline
    value class DependencyBundle<EventT>(
        val sourceEventStream: EventStreamImpl<EventT>,
    )

    override fun startNotifying(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<EventT>,
    ): NotificationProcess<DependencyBundle<EventT>> = object : NotificationProcess<DependencyBundle<EventT>> {
        private val sourceEventStreamSubscription = dependencyBundle.sourceEventStream.subscribe(
            rewiringContext = rewiringContext,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    eventOccurrence: EventOccurrence<EventT>?,
                    isTerminating: Boolean,
                ) {
                    notifySubscribers(
                        propagationContext = propagationContext,
                        eventOccurrence = eventOccurrence?.map(transform),
                        isTerminating = isTerminating,
                    )
                }
            },
        )

        override fun stopNotifying(
            rewiringContext: Transaction.RewiringContext,
        ): MapEventStreamImplAlt.DependencyBundle<EventT> {
            val sourceEventStream = sourceEventStreamSubscription.unsubscribe(
                rewiringContext = rewiringContext,
            )

            return DependencyBundle(
                sourceEventStream = sourceEventStream,
            )
        }
    }
}

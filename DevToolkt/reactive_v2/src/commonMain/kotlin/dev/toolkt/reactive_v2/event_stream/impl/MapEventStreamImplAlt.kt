package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal class MapEventStreamImplAlt<EventT, TransformedEventT>(
    sourceEventStream: EventStreamImpl<EventT>,
    private val transform: (EventT) -> TransformedEventT,
) : StatelessEventStreamImplAlt<
        /* EventT = */ TransformedEventT,
        /* DependencyBundleT = */ MapEventStreamImplAlt.DependencyBundle<EventT>,
        /* SubscriptionBundleT = */ MapEventStreamImplAlt.SubscriptionBundle<EventT>,
        >(
    initialDependency = DependencyBundle(
        sourceEventStream = sourceEventStream,
    ),
) {
    @JvmInline
    value class DependencyBundle<EventT>(
        val sourceEventStream: EventStreamImpl<EventT>,
    )

    @JvmInline
    value class SubscriptionBundle<EventT>(
        val sourceEventStreamSubscription: Subscription<EventT>,
    )

    override fun subscribeToDependencies(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<EventT>,
    ): SubscriptionBundle<EventT> = SubscriptionBundle(
        sourceEventStreamSubscription = dependencyBundle.sourceEventStream.subscribe(
            rewiringContext = rewiringContext,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    event: EventT,
                ) {
                    notifySubscribers(
                        propagationContext = propagationContext,
                        event = transform(event),
                    )
                }
            },
        )
    )

    override fun captureDependencies(
        rewiringContext: Transaction.RewiringContext,
        subscriptionBundle: SubscriptionBundle<EventT>,
    ): DependencyBundle<EventT> = DependencyBundle(
        sourceEventStream = subscriptionBundle.sourceEventStreamSubscription.linkedOrigin,
    )
}

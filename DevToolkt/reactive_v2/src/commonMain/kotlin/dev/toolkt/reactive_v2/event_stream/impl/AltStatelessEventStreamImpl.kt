package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal abstract class AltStatelessEventStreamImpl<
        EventT,
        DependencyBundleT,
        SubscriptionBundleT,
        >(
    initialDependency: DependencyBundleT,
) : EventStreamImpl<EventT>() {
    sealed interface Mode<
            out DependencyBundleT,
            out SubscriptionBundleT,
            >

    @JvmInline
    value class IdleMode<DependencyT>(
        val dependency: DependencyT,
    ) : Mode<DependencyT, Nothing>

    @JvmInline
    value class LiveMode<SubscriptionT>(
        val subscription: SubscriptionT,
    ) : Mode<Nothing, SubscriptionT>

    private var currentMode: Mode<DependencyBundleT, SubscriptionBundleT> = IdleMode(
        dependency = initialDependency,
    )

    final override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@AltStatelessEventStreamImpl.currentMode as? IdleMode<DependencyBundleT>
            ?: throw AssertionError("The stream is not in the idle mode")

        this.currentMode = LiveMode(
            subscription = subscribeToDependencies(
                rewiringContext = rewiringContext,
                dependencyBundle = currentMode.dependency,
            ),
        )
    }

    final override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@AltStatelessEventStreamImpl.currentMode as? LiveMode<SubscriptionBundleT>
            ?: throw AssertionError("The stream is not in the live mode")

        this.currentMode = IdleMode(
            dependency = captureDependencies(
                rewiringContext = rewiringContext,
                subscriptionBundle = currentMode.subscription,
            ),
        )
    }

    abstract fun subscribeToDependencies(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundleT,
    ): SubscriptionBundleT

    abstract fun captureDependencies(
        rewiringContext: Transaction.RewiringContext,
        subscriptionBundle: SubscriptionBundleT,
    ): DependencyBundleT
}

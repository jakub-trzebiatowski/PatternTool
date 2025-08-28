package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import kotlin.jvm.JvmInline

internal abstract class AltStatelessEventStreamImpl<
        EventT,
        ComboDependencyT,
        ComboSubscriptionT,
        >(
    initialDependency: ComboDependencyT,
) : ManagedEventStreamImpl<EventT>() {
    sealed interface Mode<out ComboDependencyT, out ComboSubscriptionT>

    @JvmInline
    value class IdleMode<DependencyT>(
        val dependency: DependencyT,
    ) : Mode<DependencyT, Nothing>

    @JvmInline
    value class LiveMode<SubscriptionT>(
        val subscription: SubscriptionT,
    ) : Mode<Nothing, SubscriptionT>

    private var currentMode: Mode<ComboDependencyT, ComboSubscriptionT> = IdleMode(
        dependency = initialDependency,
    )

    final override fun resume(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@AltStatelessEventStreamImpl.currentMode as? IdleMode<ComboDependencyT>
            ?: throw AssertionError("The stream is not in the idle mode")

        this.currentMode = LiveMode(
            subscription = subscribeToDependency(
                rewiringContext = rewiringContext,
                comboDependency = currentMode.dependency,
            ),
        )
    }

    final override fun pause(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@AltStatelessEventStreamImpl.currentMode as? LiveMode<ComboSubscriptionT>
            ?: throw AssertionError("The stream is not in the live mode")

        this.currentMode = IdleMode(
            dependency = extractLinkedDependency(
                rewiringContext = rewiringContext,
                comboSubscription = currentMode.subscription,
            ),
        )
    }

    abstract fun subscribeToDependency(
        rewiringContext: Transaction.RewiringContext,
        comboDependency: ComboDependencyT,
    ): ComboSubscriptionT

    abstract fun extractLinkedDependency(
        rewiringContext: Transaction.RewiringContext,
        comboSubscription: ComboSubscriptionT,
    ): ComboDependencyT
}

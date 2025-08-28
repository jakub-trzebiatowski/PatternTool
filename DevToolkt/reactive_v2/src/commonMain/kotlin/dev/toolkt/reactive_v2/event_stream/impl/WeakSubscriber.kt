package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.reactive_v2.Transaction

internal abstract class WeakSubscriber<TargetT : Any, in EventT>(
    target: TargetT,
) : Subscriber<EventT>() {
    private val targetWeakRef = PlatformWeakReference(target)

    final override fun handleEvent(
        propagationContext: Transaction.PropagationContext,
        event: EventT,
    ) {
        val target = targetWeakRef.get() ?: return

        handleEvent(
            propagationContext = propagationContext,
            target = target,
            event = event,
        )
    }

    abstract fun handleEvent(
        propagationContext: Transaction.PropagationContext,
        target: TargetT,
        event: EventT,
    )
}

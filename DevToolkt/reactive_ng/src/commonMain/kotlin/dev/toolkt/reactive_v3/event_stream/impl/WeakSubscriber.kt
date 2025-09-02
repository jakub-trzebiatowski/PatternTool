package dev.toolkt.reactive_v3.event_stream.impl

import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.reactive_v3.Transaction

internal abstract class WeakSubscriber<TargetT : Any, in EventT>(
    target: TargetT,
) : Subscriber<EventT>() {
    private val targetWeakRef = PlatformWeakReference(target)

    final override fun handleEvent(
        propagationContext: Transaction.PropagationContext,
        eventOccurrence: EventStreamImpl.EventOccurrence<EventT>?,
        isTerminating: Boolean
    ) {
        val target = targetWeakRef.get() ?: return

        handleEvent(
            propagationContext = propagationContext,
            target = target,
            eventOccurrence = eventOccurrence,
            isTerminating = isTerminating,
        )
    }

    abstract fun handleEvent(
        propagationContext: Transaction.PropagationContext,
        target: TargetT,
        eventOccurrence: EventStreamImpl.EventOccurrence<EventT>?,
        isTerminating: Boolean,
    )
}

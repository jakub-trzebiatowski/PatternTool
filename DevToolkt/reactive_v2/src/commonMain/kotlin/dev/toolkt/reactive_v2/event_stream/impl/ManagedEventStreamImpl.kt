package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal abstract class ManagedEventStreamImpl<EventT>() : EventStreamImpl<EventT>() {
    final override fun onFirstSubscriberAdded(
        context: Transaction.RewiringContext,
    ) {
        resume(
            context = context,
        )
    }

    @Suppress("UNCHECKED_CAST")
    final override fun onLastSubscriberRemoved(
        context: Transaction.RewiringContext,
    ) {
        pause(
            context = context,
        )
    }

    abstract fun resume(
        context: Transaction.RewiringContext,
    )

    abstract fun pause(
        context: Transaction.RewiringContext,
    )
}

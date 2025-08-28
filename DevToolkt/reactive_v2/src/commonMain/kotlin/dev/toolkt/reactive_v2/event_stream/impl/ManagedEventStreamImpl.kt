package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal abstract class ManagedEventStreamImpl<EventT>() : EventStreamImpl<EventT>() {
    final override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        resume(
            rewiringContext = rewiringContext,
        )
    }

    @Suppress("UNCHECKED_CAST")
    final override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        pause(
            rewiringContext = rewiringContext,
        )
    }

    abstract fun resume(
        rewiringContext: Transaction.RewiringContext,
    )

    abstract fun pause(
        rewiringContext: Transaction.RewiringContext,
    )
}

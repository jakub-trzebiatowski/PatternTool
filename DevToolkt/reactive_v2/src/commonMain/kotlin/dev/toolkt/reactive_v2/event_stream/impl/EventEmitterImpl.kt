package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal class EventEmitterImpl<EventT> private constructor() : EventStreamImpl<EventT>() {
    override fun resolve(): EventStreamImpl<EventT> {
        TODO("Not yet implemented")
    }

    override val isTerminated: Boolean
        get() = TODO("Not yet implemented")

    override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        TODO("Not yet implemented")
    }

    override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        TODO("Not yet implemented")
    }
}

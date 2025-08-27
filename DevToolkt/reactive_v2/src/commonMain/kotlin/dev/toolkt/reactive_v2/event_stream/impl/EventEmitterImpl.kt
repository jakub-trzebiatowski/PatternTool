package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction

internal class EventEmitterImpl<EventT> private constructor() : EventStreamImpl<EventT>() {
    override fun onFirstSubscriberAdded(context: Transaction.RewiringContext) {
        TODO("Not yet implemented")
    }

    override fun onLastSubscriberRemoved(context: Transaction.RewiringContext) {
        TODO("Not yet implemented")
    }
}

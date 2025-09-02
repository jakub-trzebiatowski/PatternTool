package dev.toolkt.reactive_v3.event_stream.impl

import dev.toolkt.reactive_v3.PropagationOperation
import dev.toolkt.reactive_v3.Transaction

internal abstract class Subscriber<in EventT> {
    @PropagationOperation
    abstract fun handleEvent(
        propagationContext: Transaction.PropagationContext,
        eventOccurrence: EventStreamImpl.EventOccurrence<EventT>?,
        isTerminating: Boolean,
    )
}

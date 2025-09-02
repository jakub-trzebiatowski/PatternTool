package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.OperatedEventStream
import dev.toolkt.reactive_v3.event_stream.impl.EventStreamImpl

@Suppress("TestFunctionName")
fun <EventT> FakeEventStreamSource(): EventStream<EventT> = OperatedEventStream(
    impl = FakeEventStreamSourceImpl(),
)

private class FakeEventStreamSourceImpl<EventT> : EventStreamImpl<EventT>() {
    override fun resolve(): EventStreamImpl<EventT> = this

    override val isTerminated: Boolean
        get() = false

    override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }

    override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        TODO("Not yet implemented")
    }

    fun emitExternally(
        eventT: EventT,
        isTerminating: Boolean = false,
    ) {
        Transaction.propagate { propagationContext ->
            notifySubscribers(
                propagationContext = propagationContext,
                eventOccurrence = EventOccurrence(eventT),
                isTerminating = isTerminating,
            )
        }
    }
}

package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.MomentContext
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.LiveEventStream
import dev.toolkt.reactive_v3.event_stream.vertices.StatelessEventStreamVertex
import dev.toolkt.reactive_v3.event_stream.vertices.EventStreamVertex

// TODO: Rename some variables using this class
internal class FakeSourceEventStream<EventT> : LiveEventStream<EventT>() {
    private inner class FakeSourceEventStreamVertex : StatelessEventStreamVertex<EventT>() {
        override fun refresh(): EventStreamVertex<EventT> = this

        override fun resume() {
        }

        override fun pause() {
        }

        fun process(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            propagateEvent(
                propagationContext = propagationContext,
                event = event,
            )
        }
    }

    private val fakeVertex = FakeSourceEventStreamVertex()

    override val vertex: EventStreamVertex<EventT>
        get() = fakeVertex


    /**
     * Emit an event from the fake event stream inside a transaction.
     */
    fun emitExternally(
        event: EventT,
    ) {
        Transaction.propagate { propagationContext ->
            fakeVertex.process(
                propagationContext = propagationContext,
                event = event,
            )
        }
    }

    /**
     * Emit an event from the fake event stream inside a transaction, and run the given block at the end of that
     * transaction.
     */
    fun <ResultT> emitExternally(
        event: EventT,
        block: context(MomentContext) () -> ResultT,
    ): ResultT = Transaction.propagate { propagationContext ->
        fakeVertex.process(
            propagationContext = propagationContext,
            event = event,
        )

        with(
            MomentContext(propagationContext = propagationContext),
        ) {
            block()
        }
    }

    val listenerCount: Int
        get() = fakeVertex.listenerCount
}

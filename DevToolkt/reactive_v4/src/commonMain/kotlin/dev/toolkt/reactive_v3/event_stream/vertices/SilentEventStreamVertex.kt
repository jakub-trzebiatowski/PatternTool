package dev.toolkt.reactive_v4.event_stream.vertices

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.event_stream.EventStream

data object SilentEventStreamVertex : EventStreamVertex<Nothing>() {
    override fun ensureFresh(): SilentEventStreamVertex = this

    override fun wrap(): EventStream<Nothing> {
        TODO("Not yet implemented")
    }

    override fun <TransformedEventT> map(
        transform: (Nothing) -> TransformedEventT,
    ): EventStreamVertex<TransformedEventT> = SilentEventStreamVertex

    override fun single(
        propagationContext: Transaction.PropagationContext,
    ): EventStreamVertex<Nothing> = SilentEventStreamVertex

    override fun take(
        propagationContext: Transaction.PropagationContext,
        totalCount: Int,
    ): EventStreamVertex<Nothing> = SilentEventStreamVertex
}
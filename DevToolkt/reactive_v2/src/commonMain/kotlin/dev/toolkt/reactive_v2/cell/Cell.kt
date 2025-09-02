package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.event_stream.EventStream

interface Cell<out ValueT> {
    val updatedValues: EventStream<ValueT>

    val newValues: EventStream<ValueT>

    fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): Cell<TransformedValueT>

    context(momentContext: MomentContext) fun sample(): ValueT
}

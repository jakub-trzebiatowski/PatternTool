package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.event_stream.EventStream
import dev.toolkt.reactive_v2.event_stream.NeverEventStream
import kotlin.jvm.JvmInline

@JvmInline
value class ConstCell<ValueT> internal constructor(
    val constValue: ValueT,
) : Cell<ValueT> {
    override val updatedValues: EventStream<ValueT>
        get() = NeverEventStream

    override val newValues: EventStream<ValueT>
        get() = NeverEventStream

    context(momentContext: MomentContext) override fun sample(): ValueT = constValue

    override fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): ConstCell<TransformedValueT> = ConstCell(
        constValue = transform(constValue),
    )
}

package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.event_stream.EventStream
import kotlin.jvm.JvmInline

@JvmInline
value class Cell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
) {
    val newValues: EventStream<ValueT>
        get() = TODO()

    fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): Cell<TransformedValueT> = TODO()
}

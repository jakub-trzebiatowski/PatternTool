package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.cell.impl.MapCellImplAlt
import dev.toolkt.reactive_v2.event_stream.EventStream
import kotlin.jvm.JvmInline

@JvmInline
value class Cell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
) {
    val updatedValues: EventStream<ValueT>
        get() = EventStream(
            impl = impl.updatedValues,
        )

    val newValues: EventStream<ValueT>
        get() = EventStream(
            impl = impl.newValues,
        )

    context(momentContext: MomentContext) fun sample(): ValueT = impl.sampleOldValue()

    fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): Cell<TransformedValueT> = Cell(
        impl = MapCellImplAlt(
            sourceCell = impl,
            transform = transform,
        ),
    )
}

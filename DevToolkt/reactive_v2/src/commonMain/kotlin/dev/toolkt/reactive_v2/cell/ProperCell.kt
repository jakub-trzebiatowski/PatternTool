package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.cell.impl.MapCellImplAlt
import dev.toolkt.reactive_v2.event_stream.ProperEventStream
import kotlin.jvm.JvmInline

@JvmInline
value class ProperCell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
): Cell<ValueT> {
    override val updatedValues: ProperEventStream<ValueT>
        get() = ProperEventStream(
            impl = impl.updatedValues,
        )

    override val newValues: ProperEventStream<ValueT>
        get() = ProperEventStream(
            impl = impl.newValues,
        )

    context(momentContext: MomentContext) override fun sample(): ValueT = impl.sampleOldValue()

    override fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): ProperCell<TransformedValueT> = ProperCell(
        impl = MapCellImplAlt(
            sourceCell = impl,
            transform = transform,
        ),
    )
}

package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.cell.impl.MapCellImplAlt
import dev.toolkt.reactive_v2.event_stream.EventStream
import dev.toolkt.reactive_v2.event_stream.NeverEventStream
import dev.toolkt.reactive_v2.event_stream.IntermediateEventStream

sealed interface Cell<out ValueT>

context(momentContext: MomentContext) fun <ValueT> Cell<ValueT>.sample(): ValueT = when (this) {
    is ConstCell<ValueT> -> constValue

    is ProperCell<ValueT> -> impl.sampleOldValue()
}

fun <ValueT, TransformedValueT> Cell<ValueT>.map(
    transform: (ValueT) -> TransformedValueT,
): Cell<TransformedValueT> = when (this) {
    is ConstCell<ValueT> -> MapConstCell(
        source = this,
        transform = transform,
    )

    is ProperCell<ValueT> -> IntermediateCell(
        impl = MapCellImplAlt(
            sourceCell = impl,
            transform = transform,
        ),
    )
}

val <ValueT> Cell<ValueT>.newValues: EventStream<ValueT>
    get() = when (this) {
        is ConstCell<ValueT> -> NeverEventStream

        is ProperCell<ValueT> -> IntermediateEventStream(
            impl = impl.newValues,
        )
    }

val <ValueT> Cell<ValueT>.updatedValues: EventStream<ValueT>
    get() = when (this) {
        is ConstCell<ValueT> -> NeverEventStream

        is ProperCell<ValueT> -> IntermediateEventStream(
            impl = impl.updatedValues,
        )
    }

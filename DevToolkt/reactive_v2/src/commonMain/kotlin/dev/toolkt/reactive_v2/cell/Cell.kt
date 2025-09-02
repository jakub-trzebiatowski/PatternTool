package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.cell.impl.MapCellImpl
import dev.toolkt.reactive_v2.event_stream.EventStream
import dev.toolkt.reactive_v2.event_stream.NeverEventStream
import dev.toolkt.reactive_v2.event_stream.IntermediateEventStream

sealed interface Cell<out ValueT> {
    companion object {
        fun <ValueT1, ValueT2, ResultT> map2(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            transform: (ValueT1, ValueT2) -> ResultT,
        ): Cell<ResultT> = TODO()

        fun <ValueT1, ValueT2, ValueT3, ResultT> map3(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> ResultT,
        ): Cell<ResultT> = TODO()

        fun <ValueT1, ValueT2, ValueT3, ValueT4, ResultT> map4(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            cell4: Cell<ValueT4>,
            transform: (ValueT1, ValueT2, ValueT3, ValueT4) -> ResultT,
        ): Cell<ResultT> = TODO()

        fun <ValueT> switch(
            outerCell: Cell<Cell<ValueT>>,
        ): Cell<ValueT> = TODO()
    }
}

context(momentContext: MomentContext) fun <ValueT> Cell<ValueT>.sample(): ValueT = when (this) {
    is ConstCell<ValueT> -> constValue

    is LiveCell<ValueT> -> impl.sampleOldValue()
}

fun <ValueT, TransformedValueT> Cell<ValueT>.map(
    transform: (ValueT) -> TransformedValueT,
): Cell<TransformedValueT> = when (this) {
    is ConstCell<ValueT> -> MapConstCell(
        source = this,
        transform = transform,
    )

    is LiveCell<ValueT> -> IntermediateCell(
        impl = MapCellImpl(
            sourceCell = impl,
            transform = transform,
        ),
    )
}

val <ValueT> Cell<ValueT>.newValues: EventStream<ValueT>
    get() = when (this) {
        is ConstCell<ValueT> -> NeverEventStream

        is LiveCell<ValueT> -> IntermediateEventStream(
            impl = impl.newValues,
        )
    }

val <ValueT> Cell<ValueT>.updatedValues: EventStream<ValueT>
    get() = when (this) {
        is ConstCell<ValueT> -> NeverEventStream

        is LiveCell<ValueT> -> IntermediateEventStream(
            impl = impl.updatedValues,
        )
    }

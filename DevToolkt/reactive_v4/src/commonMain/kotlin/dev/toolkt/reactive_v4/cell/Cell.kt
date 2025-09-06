package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.MomentContext
import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.Map2DynamicCellVertex
import dev.toolkt.reactive_v4.cell.vertices.Map3DynamicCellVertex
import dev.toolkt.reactive_v4.cell.vertices.SwitchCellVertex
import dev.toolkt.reactive_v4.event_stream.EventStream

sealed interface Cell<out ValueT> {
    companion object {
        fun <ValueT1, ValueT2, ResultT> map2(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            transform: (ValueT1, ValueT2) -> ResultT,
        ): Cell<ResultT> = Map2DynamicCellVertex.fresh(
            uncheckedSourceCell1 = cell1.vertex,
            uncheckedSourceCell2 = cell2.vertex,
            transform = transform,
        ).wrap()

        fun <ValueT1, ValueT2, ValueT3, ResultT> map3(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> ResultT,
        ): Cell<ResultT> = Map3DynamicCellVertex.fresh(
            uncheckedSourceCell1 = cell1.vertex,
            uncheckedSourceCell2 = cell2.vertex,
            uncheckedSourceCell3 = cell3.vertex,
            transform = transform,
        ).wrap()

        fun <ValueT1, ValueT2, ValueT3, ValueT4, ResultT> map4(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            cell4: Cell<ValueT4>,
            transform: (ValueT1, ValueT2, ValueT3, ValueT4) -> ResultT,
        ): Cell<ResultT> = TODO()

        fun <ValueT> switch(
            outerCell: Cell<Cell<ValueT>>,
        ): Cell<ValueT> = SwitchCellVertex.fresh(
            uncheckedOuterCell = outerCell.vertex,
        ).wrap()
    }

    val vertex: CellVertex<ValueT>
}

context(momentContext: MomentContext) fun <ValueT> Cell<ValueT>.sample(): ValueT = vertex.retrieveValue()

fun <ValueT, TransformedValueT> Cell<ValueT>.map(
    transform: (ValueT) -> TransformedValueT,
): Cell<TransformedValueT> = vertex.map(
    transform = transform,
).wrap()

val <ValueT> Cell<ValueT>.newValues: EventStream<ValueT>
    get() = TODO()

val <ValueT> Cell<ValueT>.updatedValues: EventStream<ValueT>
    get() = TODO()

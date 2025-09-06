package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.MomentContext
import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.vertices.CellVertex
import dev.toolkt.reactive_v4.cell.vertices.Map2DynamicCellVertex
import dev.toolkt.reactive_v4.cell.vertices.Map3DynamicCellVertex
import dev.toolkt.reactive_v4.cell.vertices.SwitchCellVertex
import dev.toolkt.reactive_v4.event_stream.EventStream

sealed class Cell<out ValueT> {
    companion object {
        context(pureContext: PureContext) fun <ValueT1, ValueT2, ResultT> map2(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            transform: (ValueT1, ValueT2) -> ResultT,
        ): Cell<ResultT> = Map2DynamicCellVertex.fresh(
            probingContext = pureContext.probingContext,
            freshSourceCellVertex1 = cell1.getFreshVertex(
                probingContext = pureContext.probingContext,
            ),
            freshSourceCellVertex2 = cell2.getFreshVertex(
                probingContext = pureContext.probingContext,
            ),
            transform = transform,
        ).wrap()

        context(pureContext: PureContext) fun <ValueT1, ValueT2, ValueT3, ResultT> map3(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> ResultT,
        ): Cell<ResultT> = Map3DynamicCellVertex.fresh(
            freshSourceCellVertex1 = cell1.getFreshVertex(
                probingContext = pureContext.probingContext,
            ),
            freshSourceCellVertex2 = cell2.getFreshVertex(
                probingContext = pureContext.probingContext,
            ),
            freshSourceCellVertex3 = cell3.getFreshVertex(
                probingContext = pureContext.probingContext,
            ),
            transform = transform,
        ).wrap()

        context(pureContext: PureContext) fun <ValueT1, ValueT2, ValueT3, ValueT4, ResultT> map4(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            cell4: Cell<ValueT4>,
            transform: (ValueT1, ValueT2, ValueT3, ValueT4) -> ResultT,
        ): Cell<ResultT> = TODO()

        context(pureContext: PureContext) fun <ValueT> switch(
            outerCell: Cell<Cell<ValueT>>,
        ): Cell<ValueT> = SwitchCellVertex.fresh(
            probingContext = pureContext.probingContext,
            freshOuterCellVertex = outerCell.getFreshVertex(
                probingContext = pureContext.probingContext,
            ),
        ).wrap()
    }

    internal abstract fun getPossiblyStaleVertex(): CellVertex<ValueT>

    internal abstract fun getFreshVertex(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT>
}

context(momentContext: MomentContext) fun <ValueT> Cell<ValueT>.sample(): ValueT = getFreshVertex(
    probingContext = momentContext.probingContext,
).retrieveStableValue(
    probingContext = momentContext.probingContext,
)

context(pureContext: PureContext) fun <ValueT, TransformedValueT> Cell<ValueT>.map(
    transform: (ValueT) -> TransformedValueT,
): Cell<TransformedValueT> = getFreshVertex(
    probingContext = pureContext.probingContext,
).map(
    transform = transform,
).wrap()

val <ValueT> Cell<ValueT>.newValues: EventStream<ValueT>
    get() = TODO()

val <ValueT> Cell<ValueT>.updatedValues: EventStream<ValueT>
    get() = TODO()

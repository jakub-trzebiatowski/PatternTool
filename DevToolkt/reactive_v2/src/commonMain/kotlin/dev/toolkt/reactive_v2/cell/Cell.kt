package dev.toolkt.reactive_v2.cell

// TODO: Make a value class?
interface Cell<ValueT> {
    val impl: CellImpl<ValueT>
}

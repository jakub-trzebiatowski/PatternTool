package dev.toolkt.reactive.cell

// TODO: Make a value class?
interface Cell<ValueT> {
    val impl: CellImpl<ValueT>
}

package dev.toolkt.reactive.cell

interface Cell<ValueT> {
    val impl: CellImpl<ValueT>
}

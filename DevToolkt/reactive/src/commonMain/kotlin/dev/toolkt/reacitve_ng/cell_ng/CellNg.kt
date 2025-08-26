package dev.toolkt.reacitve_ng.cell_ng

interface CellNg<ValueT> {
    val impl: CellImpl<ValueT>
}

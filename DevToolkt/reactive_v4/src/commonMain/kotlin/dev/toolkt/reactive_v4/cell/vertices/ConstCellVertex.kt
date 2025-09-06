package dev.toolkt.reactive_v4.cell.vertices

internal class ConstCellVertex<ValueT>(
    val constValue: ValueT,
) : InertCellVertex<ValueT>() {
    override fun retrieveInertValue(): ValueT = constValue
}

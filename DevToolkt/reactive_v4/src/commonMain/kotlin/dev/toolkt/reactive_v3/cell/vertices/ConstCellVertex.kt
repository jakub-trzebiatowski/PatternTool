package dev.toolkt.reactive_v4.cell.vertices

class ConstCellVertex<ValueT>(
    val constValue: ValueT,
) : InertCellVertex<ValueT>() {
    override fun resolveValue(): ValueT = constValue
}

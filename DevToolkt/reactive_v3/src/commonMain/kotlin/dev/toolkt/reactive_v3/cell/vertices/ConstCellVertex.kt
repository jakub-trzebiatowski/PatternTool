package dev.toolkt.reactive_v3.cell.vertices

class ConstCellVertex<ValueT>(
    val constValue: ValueT,
) : InertCellVertex<ValueT>() {
    override fun resolveValue(): ValueT = constValue
}

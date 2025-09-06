package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction

class ConstCellVertex<ValueT>(
    val constValue: ValueT,
) : InertCellVertex<ValueT>() {
    override fun retrieveInertValue(): ValueT = constValue


}

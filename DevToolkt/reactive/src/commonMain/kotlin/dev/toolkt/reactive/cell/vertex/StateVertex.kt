package dev.toolkt.reactive.cell.vertex

abstract class StateVertex<ValueT> {
    abstract fun getCurrentValue(): ValueT
}

package dev.toolkt.reactive.cell.vertex

import dev.toolkt.reactive.event_stream.vertex.EventStreamVertex

abstract class CellVertex<ValueT> {
    abstract val stateVertex: StateVertex<ValueT>

    abstract val newValuesVertex: EventStreamVertex<ValueT>
}

package dev.toolkt.reactive_v3.cell

class OperatedCell<ValueT>(
    initialVertex: CellVertex<ValueT>,
) : Cell<ValueT> {
    private var vertex: CellVertex<ValueT> = initialVertex
}

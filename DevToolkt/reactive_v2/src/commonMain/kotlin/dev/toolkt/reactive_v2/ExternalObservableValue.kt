package dev.toolkt.reactive_v2

import dev.toolkt.reactive_v2.cell.Cell
import dev.toolkt.reactive_v2.event_stream.impl.UnmanagedExternalCellImpl

/**
 * An external observable value that can be integrated with the reactive system.
 */
interface ExternalObservableValue<ValueT> {
    /**
     * An external variable representing the previous value of the observable value.
     *
     * This variable's value should not be updated before the new value is emitted
     * by [newValuesSource], as the reactive system may need to access the old value
     * during the transaction.
     */
    val oldValueVariable: ExternalVariable<ValueT>

    /**
     * An external event source providing new values of the observable value.
     */
    val newValuesSource: ExternalEventSource<ValueT>
}

/**
 * Wrap this external observable value into a cell.
 */
@PureOperation
fun <ValueT> ExternalObservableValue<ValueT>.wrap(): Cell<ValueT> = Cell(
    impl = UnmanagedExternalCellImpl.bind(
        externalSource = this,
    ),
)

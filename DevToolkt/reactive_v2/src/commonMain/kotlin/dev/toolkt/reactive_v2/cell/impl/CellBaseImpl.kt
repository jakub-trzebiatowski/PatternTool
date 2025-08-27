package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Pin
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl

internal abstract class CellBaseImpl<ValueT> {
    abstract fun sampleOldValue(): ValueT

    abstract fun observe(
        context: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ): Observation<ValueT>

    abstract fun pin(
        context: Transaction.RewiringContext,
    ): Pin?

    /**
     * An event stream that emits the updated (new) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly better
     * performance than [newValues] (as it always uses the updated value computed
     * by the cell itself), but might result in  a slightly higher memory usage
     * (as it keeps the original cell and its dependencies alive).
     */
    abstract val updatedValues: EventStreamImpl<ValueT>

    /**
     * An event stream that emits the new (updated) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly worse
     * performance than [updatedValues] (as it might need to compute the new value
     * on its own), but might result in a slightly lower memory usage
     * (as it doesn't keep the original cell and its cell dependencies alive).
     *
     * When the particular cell implementation doesn't have a possibility not
     * to keep its dependencies alive (as it relies on its cell dependencies
     * values to compute its new value), this stream might be equivalent to the
     * one returned by [updatedValues].
     *
     * When the particular cell implementation is forced to keep its cell
     * dependencies alive (as it relies on its cell dependencies values to
     * compute its new value), this stream might be equivalent to the one
     * returned by [updatedValues].
     */
    internal open val newValues: EventStreamImpl<ValueT>
        get() = updatedValues
}

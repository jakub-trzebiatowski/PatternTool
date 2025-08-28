package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Pin
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl

internal abstract class CellImpl<ValueT> {
    internal class ManagedObservation<ValueT>(
        initialOrigin: ManagedCellImpl<ValueT>,
        val observer: Observer<ValueT>,
    ) : Observation<ValueT> {
        companion object {
            fun <ValueT> setup(
                context: Transaction.RewiringContext,
                initialOrigin: ManagedCellImpl<ValueT>,
                observer: Observer<ValueT>,
            ): ManagedObservation<ValueT> {
                val managedObservation = ManagedObservation(
                    initialOrigin = initialOrigin,
                    observer = observer,
                )

                initialOrigin.addObservation(
                    context = context,
                    observation = managedObservation,
                )

                return managedObservation
            }
        }

        private var _linkedOrigin: ManagedCellImpl<ValueT> = initialOrigin

        override fun relink(
            newOrigin: ManagedCellImpl<ValueT>,
        ) {
            _linkedOrigin = newOrigin
        }

        override val linkedOrigin: ManagedCellImpl<ValueT>
            get() = _linkedOrigin

        override fun observe(
            rewiringContext: Transaction.RewiringContext,
        ) {
            linkedOrigin.addObservation(
                context = rewiringContext,
                observation = this,
            )
        }

        override fun unobserve(
            rewiringContext: Transaction.RewiringContext,
        ): ManagedCellImpl<ValueT> {
            val finalOrigin = linkedOrigin

            finalOrigin.removeObservation(
                context = rewiringContext,
                observation = this,
            )

            return finalOrigin
        }
    }

    abstract fun sampleOldValue(): ValueT

    abstract fun observe(
        context: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ): Observation<ValueT>

    abstract fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Pin?

    fun bindObserver(
        observer: Observer<ValueT>,
    ): Observation<ValueT> = ManagedObservation(
        // TODO: Remove this cast (nuke CellImpl)?
        initialOrigin = this as ManagedCellImpl<ValueT>,
        observer = observer,
    )

    /**
     * An event stream that emits the updated (new) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly better
     * performance than [newValues] (as it always uses the updated value computed
     * by the cell itself), but might result in a slightly higher memory usage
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
     * When the particular cell implementation is forced to keep its cell
     * dependencies alive (as it relies on its cell dependencies values to
     * compute its new value), this stream might be equivalent to the one
     * returned by [updatedValues].
     */
    internal open val newValues: EventStreamImpl<ValueT>
        get() = updatedValues
}

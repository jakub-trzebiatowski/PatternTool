package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.addAll
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.Pin
import dev.toolkt.reactive_v3.event_stream.impl.EventStreamImpl
import kotlin.jvm.JvmInline

// TODO: Extract ProperCellImpl for non-const cell with a set of observations
internal abstract class CellImpl<ValueT> {
    @JvmInline
    value class ValueUpdate<out ValueT>(
        val newValue: ValueT,
    ) {
        val asEventOccurrence: EventStreamImpl.EventOccurrence<ValueT>
            get() = EventStreamImpl.EventOccurrence(
                event = newValue,
            )

        fun <TransformedValueT> map(
            transformer: (ValueT) -> TransformedValueT,
        ): ValueUpdate<TransformedValueT> = ValueUpdate(
            newValue = transformer(newValue),
        )
    }

    /**
     * Observers are delegates from the dependents that are interested in being
     * notified when the value of this cell changes.
     */
    // FIXME: Store observations, so they can be relinked
    // TODO: Move to `CellImpl` and add `onFirstObserverAdded` / `onLastObserverRemoved` hooks
    private val observations: PlatformNativeSet<ManagedObservation<ValueT>> by lazy {
        platformNativeSetOf()
    }

    internal val observerCount: Int
        get() = observations.size

    fun bindObserver(
        observer: Observer<ValueT>,
    ): Observation<ValueT> = ManagedObservation(
        // TODO: Remove this cast (nuke CellImpl)?
        initialOrigin = this,
        observer = observer,
    )

    // TODO: Split to `observe` and `observeDirectly`, make `observeDirectly` protected, add `successor` abstract property (?)
    fun observe(
        rewiringContext: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ): Observation<ValueT> = ManagedObservation.setup(
        context = rewiringContext,
        initialOrigin = this,
        observer = observer,
    )

    protected fun updateValue(
        propagationContext: Transaction.PropagationContext,
        valueUpdate: ValueUpdate<ValueT>?,
        isFreezing: Boolean,
    ) {
        if (valueUpdate != null) {
            storeNewValue(
                propagationContext = propagationContext,
                newValue = valueUpdate.newValue,
            )
        }

        notifyObservers(
            propagationContext = propagationContext,
            valueUpdate = valueUpdate,
            isFreezing = isFreezing,
        )
    }

    private fun notifyObservers(
        propagationContext: Transaction.PropagationContext,
        valueUpdate: ValueUpdate<ValueT>?,
        isFreezing: Boolean,
    ) {
        observations.forEach { observation ->
            observation.observer.handleUpdate(
                propagationContext = propagationContext,
                valueUpdate = valueUpdate,
                isFreezing = isFreezing,
            )
        }
    }

    protected fun migrateObserversTo(
        @Suppress("unused") rewiringContext: Transaction.RewiringContext,
        successorCell: CellImpl<ValueT>,
    ) {
        successorCell.observations.addAll(observations)

        observations.forEach { observation ->
            observation.relink(
                newOrigin = successorCell,
            )
        }

        observations.clear()
    }

    protected fun clearObservers() {
        observations.clear()
    }

    // TODO: Make private
    fun addObservation(
        context: Transaction.RewiringContext,
        observation: ManagedObservation<ValueT>,
    ) {
        if (isFrozen) {
            throw IllegalStateException("Cannot add observation to a frozen cell")
        }

        val wasAdded = observations.add(observation)

        if (!wasAdded) {
            throw IllegalStateException("Observation is already added")
        }

        if (observations.size == 1) {
            onFirstObserverAdded(
                rewiringContext = context,
            )
        }
    }

    // TODO: Make private
    fun removeObservation(
        context: Transaction.RewiringContext,
        observation: ManagedObservation<ValueT>,
    ) {
        val wasRemoved = observations.remove(observation)

        if (!wasRemoved) {
            throw IllegalStateException("Observation was already removed or never added")
        }

        if (observations.size == 0) {
            onLastObserverRemoved(
                rewiringContext = context,
            )
        }
    }

    /**
     * Store the cell's new value. If the cell is not (currently) actively
     * maintaining value storage, this method might do nothing.
     */
    abstract fun storeNewValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    )

    abstract fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Pin?

    /**
     * Called after the first observer is added to this cell.
     */
    open fun onFirstObserverAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }

    /**
     * Called after the last observer is removed from this cell.
     */
    open fun onLastObserverRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }

    abstract fun resolve(): CellImpl<ValueT>

    abstract val isFrozen: Boolean

    abstract fun sampleOldValue(): ValueT

    /**
     * An event stream that emits the updated (new) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly better
     * performance than [newValues] (as it always uses the updated value computed
     * by the cell itself), but might result in a slightly higher memory usage
     * (as it keeps the original cell and its dependencies alive).
     */
    val updatedValues: EventStreamImpl<ValueT>
        get() = UpdatedValuesEventStreamImpl(
            sourceCell = this.resolve(),
        )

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
    open val newValues: EventStreamImpl<ValueT>
        get() = updatedValues
}

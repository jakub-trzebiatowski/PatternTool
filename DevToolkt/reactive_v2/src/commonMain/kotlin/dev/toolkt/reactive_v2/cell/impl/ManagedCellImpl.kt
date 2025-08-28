package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.StatelessEventStreamImpl

internal abstract class ManagedCellImpl<ValueT> : CellImpl<ValueT>() {
    internal class ManagedObservation<ValueT> private constructor(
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

        private var _linkedOrigin = initialOrigin

        fun relink(
            newOrigin: ManagedCellImpl<ValueT>,
        ) {
            _linkedOrigin = newOrigin
        }

        override val linkedOrigin: ManagedCellImpl<ValueT>
            get() = _linkedOrigin

        override fun unobserve(
            context: Transaction.RewiringContext,
        ): ManagedCellImpl<ValueT> {
            val finalOrigin = linkedOrigin

            finalOrigin.removeObservation(
                context = context,
                observation = this,
            )

            return finalOrigin
        }
    }

    /**
     * A straightforward event stream implementation that emits the updated (new)
     * values of this cell whenever it updates.
     *
     * While this implementation should always be correct and have a slight
     * performance benefit (it reuses the new value computed by the cell),
     * it always keeps a strong reference to the original cell, which might
     * keep it (and its dependencies) non-collectible.
     */
    internal class UpdatedValuesEventStreamImpl<ValueT>(
        source: ManagedCellImpl<ValueT>,
    ) : StatelessEventStreamImpl<
            /* EventT = */ ValueT,
            /* ModeT = */ UpdatedValuesEventStreamImpl.Mode<ValueT>,
            /* IdleModeT = */ UpdatedValuesEventStreamImpl.IdleMode<ValueT>,
            /* LiveModeT = */ UpdatedValuesEventStreamImpl.LiveMode<ValueT>,
            >(
        initialMode = IdleMode(
            source = source,
        )
    ) {
        sealed interface Mode<ValueT>

        data class IdleMode<ValueT>(
            val source: CellImpl<ValueT>,
        ) : Mode<ValueT>

        data class LiveMode<ValueT>(
            val sourceObservation: Observation<ValueT>,
        ) : Mode<ValueT>

        override fun asIdleMode(
            mode: Mode<ValueT>,
        ): IdleMode<ValueT>? = mode as? IdleMode<ValueT>

        override fun asLiveMode(
            mode: Mode<ValueT>,
        ): LiveMode<ValueT>? = mode as? LiveMode<ValueT>

        override fun enterIdleMode(
            context: Transaction.RewiringContext,
            previousState: LiveMode<ValueT>,
        ): IdleMode<ValueT> = IdleMode(
            source = previousState.sourceObservation.unobserve(
                context = context,
            ),
        )

        override fun enterLiveMode(
            context: Transaction.RewiringContext,
            previousState: IdleMode<ValueT>,
        ): LiveMode<ValueT> = LiveMode(
            sourceObservation = previousState.source.observe(
                context = context,
                observer = object : Observer<ValueT>() {
                    override fun handleUpdate(
                        propagationContext: Transaction.PropagationContext,
                        newValue: ValueT,
                    ) {
                        notifySubscribers(
                            propagationContext = propagationContext,
                            event = newValue,
                        )
                    }
                },
            ),
        )
    }

    /**
     * Observers are delegates from the dependents that are interested in being
     * notified when the value of this cell changes.
     */
    // FIXME: Store observations, so they can be relinked
    // TODO: Move to `ManagedCellImpl` and add `onFirstObserverAdded` / `onLastObserverRemoved` hooks
    private val observations: PlatformNativeSet<ManagedObservation<ValueT>> by lazy {
        platformNativeSetOf()
    }

    internal val observerCount: Int
        get() = observations.size

    // TODO: Split to `observe` and `observeDirectly`, make `observeDirectly` protected, add `successor` abstract property (?)
    final override fun observe(
        context: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ): Observation<ValueT> = ManagedObservation.setup(
        context = context,
        initialOrigin = this,
        observer = observer,
    )

    protected fun updateValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        storeNewValue(
            propagationContext = propagationContext,
            newValue = newValue,
        )

        notifyObservers(
            propagationContext = propagationContext,
            newValue = newValue,
        )
    }

    private fun notifyObservers(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        observations.forEach { observation ->
            observation.observer.handleUpdate(
                propagationContext = propagationContext,
                newValue = newValue,
            )
        }
    }

    /**
     * An event stream that emits the updated (new) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly better
     * performance than [newValues] (as it always uses the updated value computed
     * by the cell itself), but might result in  a slightly higher memory usage
     * (as it keeps the original cell and its dependencies alive).
     */
    final override val updatedValues: EventStreamImpl<ValueT>
        get() = UpdatedValuesEventStreamImpl(
            source = this,
        )

    private fun addObservation(
        context: Transaction.RewiringContext,
        observation: ManagedObservation<ValueT>,
    ) {
        val wasAdded = observations.add(observation)

        if (!wasAdded) {
            throw IllegalStateException("Observation is already added")
        }

        if (observations.size == 1) {
            onFirstObserverAdded(
                context = context,
            )
        }
    }

    private fun removeObservation(
        context: Transaction.RewiringContext,
        observation: ManagedObservation<ValueT>,
    ) {
        val wasRemoved = observations.remove(observation)

        if (!wasRemoved) {
            throw IllegalStateException("Unrecognized observation")
        }

        if (observations.size == 0) {
            onLastObserverRemoved(
                context = context,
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

    /**
     * Called after the first observer is added to this cell.
     */
    open fun onFirstObserverAdded(
        context: Transaction.RewiringContext,
    ) {
    }

    /**
     * Called after the last observer is removed from this cell.
     */
    open fun onLastObserverRemoved(
        context: Transaction.RewiringContext,
    ) {
    }
}

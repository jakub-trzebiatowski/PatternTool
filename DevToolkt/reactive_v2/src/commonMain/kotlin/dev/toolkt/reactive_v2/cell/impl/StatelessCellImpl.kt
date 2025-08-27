package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Pin
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl

internal abstract class StatelessCellImpl<
        /**
         * The type of values stored in the cell.
         */
        ValueT,
        /**
         * The mode of the cell is its internal state determining whether it needs to
         * observe its dependencies or not.
         */
        ModeT,
        /**
         * The mode when the cell doesn't need to observe its dependencies,
         * either because it doesn't need to maintain its value or because it has
         * no observers on its own.
         *
         * This mode doesn't imply that the cell value doesn't (semantically) change,
         * it just means that this object doesn't need to be actively aware of that.
         * The value might be computed on demand.
         */
        InertModeT : ModeT,
        /**
         * The mode when the cell needs to observe its dependencies to keep its value
         * up to date or because it notifies its observers about value updates.
         *
         * This mode doesn't imply that the cell value really changes, it just means
         * that this cell is actively waiting for potential updates.
         *
         * This mode doesn't imply that this cell maintains its value, as it might
         * be only notifying its observers about value updates. The value might be
         * computed on demand.
         *
         * This mode doesn't imply that this cell has observers, as it might be only
         * maintaining its value.
         */
        ActiveModeT : ModeT,
        >(
    initialMode: InertModeT,
) : ManagedCellImpl<ValueT>() {
    private var _currentMode: ModeT = initialMode

    protected val currentMode: ModeT
        get() = _currentMode

    /**
     * The pin count measures how many dependents request to keep the value of
     * this cell quickly accessible.
     *
     * When the pin count is zero, the value doesn't need to be kept in memory,
     * and can be recomputed on demand.
     *
     * When the pin count is greater than zero, the value must be kept in memory
     * and kept up to date.
     */
    private var pinCount = 0

    /**
     * The reference count is the sum of the pin count and the number of observers.
     *
     * When the reference count is zero, the cell can be considered inactive,
     * and doesn't need to be subscribed to its dependencies.
     *
     * When the reference count is greater than zero, the cell is considered active,
     * and needs to be subscribed to its dependencies.
     */
    private val refCount: Int
        get() = observerCount + pinCount

    final override fun onFirstObserverAdded(
        context: Transaction.RewiringContext,
    ) {
        enterActiveModeIfInert(
            context = context,
        )
    }

    final override fun onLastObserverRemoved(
        context: Transaction.RewiringContext,
    ) {
        enterIdleModeIfUnreferenced(
            context = context,
        )
    }

    final override fun pin(
        context: Transaction.RewiringContext,
    ): Pin {
        ++pinCount

        enterActiveModeIfInert(
            context = context,
        )

        return object : Pin {
            private var wasUnpinned = false

            override fun unpin(
                context: Transaction.RewiringContext,
            ) {
                if (wasUnpinned) {
                    throw IllegalStateException("The pin has already been unpinned")
                }

                --pinCount

                enterIdleModeIfUnreferenced(
                    context = context,
                )

                wasUnpinned = true
            }
        }
    }

    private fun enterActiveModeIfInert(
        context: Transaction.RewiringContext,
    ) {
        val currentMode: InertModeT = asInertMode(
            mode = this._currentMode,
        ) ?: return

        this._currentMode = enterActiveMode(
            context = context,
            previousMode = currentMode,
        )
    }

    private fun enterIdleModeIfUnreferenced(
        context: Transaction.RewiringContext,
    ) {
        val currentMode: ActiveModeT = asActiveMode(
            mode = _currentMode,
        ) ?: throw IllegalStateException("The cell is not in the active mode")

        if (refCount == 0) {
            this._currentMode = enterInertMode(
                context = context,
                previousMode = currentMode,
            )
        }
    }

    override val newValues: EventStreamImpl<ValueT>
        get() = TODO()

    protected fun updateValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        // TODO: If the value is cached, update it

        notifyObservers(
            propagationContext = propagationContext,
            newValue = newValue,
        )
    }

    abstract fun asInertMode(
        mode: ModeT,
    ): InertModeT?

    abstract fun asActiveMode(
        mode: ModeT,
    ): ActiveModeT?

    abstract fun enterInertMode(
        context: Transaction.RewiringContext,
        previousMode: ActiveModeT,
    ): InertModeT

    abstract fun enterActiveMode(
        context: Transaction.RewiringContext,
        previousMode: InertModeT,
    ): ActiveModeT
}

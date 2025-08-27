package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Pin
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import kotlin.jvm.JvmInline

internal abstract class StatelessCellBaseImpl<
        /**
         * The type of values stored in the cell.
         */
        ValueT,
        >() : ManagedCellImpl<ValueT>() {
    @JvmInline
    value class CachedValue<ValueT>(
        val value: ValueT,
    )

    private var currentCachedValue: CachedValue<ValueT>? = null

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

    // ?
    final override val newValues: EventStreamImpl<ValueT>
        get() = TODO()

    final override fun onFirstObserverAdded(
        context: Transaction.RewiringContext,
    ) {
        if (refCount == 1) {
            activateAndInitCache(
                context = context,
            )
        }
    }

    final override fun onLastObserverRemoved(
        context: Transaction.RewiringContext,
    ) {
        if (refCount == 0) {
            dropCacheAndDeactivate(
                context = context,
            )
        }
    }

    final override fun pin(
        context: Transaction.RewiringContext,
    ): Pin {
        ++pinCount

        if (refCount == 1) {
            activateAndInitCache(
                context = context,
            )
        }

        return object : Pin {
            private var wasUnpinned = false

            override fun unpin(
                context: Transaction.RewiringContext,
            ) {
                if (wasUnpinned) {
                    throw IllegalStateException("The pin has already been unpinned")
                }

                --pinCount

                if (refCount == 0) {
                    dropCacheAndDeactivate(
                        context = context,
                    )
                }

                wasUnpinned = true
            }
        }
    }

    private fun activateAndInitCache(
        context: Transaction.RewiringContext,
    ) {
        activate(
            context = context,
        )

        currentCachedValue = CachedValue(
            value = computeValue(),
        )
    }

    private fun dropCacheAndDeactivate(
        context: Transaction.RewiringContext,
    ) {
        currentCachedValue = null

        deactivate(
            context = context,
        )
    }

    protected fun updateValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        if (currentCachedValue != null) {
            // Thought: Is it atomic? Can the cell get deactivated in the rewiring phase, so we shouldn't update the cache?
            propagationContext.enqueueMutation {
                currentCachedValue = CachedValue(
                    value = newValue,
                )
            }
        }

        notifyObservers(
            propagationContext = propagationContext,
            newValue = newValue,
        )
    }

    protected abstract fun computeValue(): ValueT

    protected abstract fun activate(
        context: Transaction.RewiringContext,
    )

    protected abstract fun deactivate(
        context: Transaction.RewiringContext,
    )
}

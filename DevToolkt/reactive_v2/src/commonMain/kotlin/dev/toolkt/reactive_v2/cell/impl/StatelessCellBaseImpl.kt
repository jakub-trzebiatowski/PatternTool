package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Pin
import kotlin.jvm.JvmInline

internal abstract class StatelessCellBaseImpl<ValueT>() : CellImpl<ValueT>() {
    @JvmInline
    value class CachedValue<ValueT>(
        val value: ValueT,
    )

    private var currentCachedValue: CachedValue<ValueT>? = null

    /**
     * The pin count measures how many dependents request to keep the value of
     * this cell quickly accessible.
     *
     * When the pin count is zero, the value is not cached, and is recomputed on
     * demand whenever [sampleOldValue] is called. The cell might still be active
     * (if it has observers).
     *
     * When the pin count is greater than zero, the value is cached and kept up
     * to date. Positive pin count implies that the cell is active.
     */
    private var pinCount = 0

    /**
     * The reference count is the sum of the pin count and the number of observers.
     *
     * When the reference count is zero, the cell is considered inactive, and should
     * not be subscribed to its dependencies or call [updateValue] in order to
     * limit resource usage.
     *
     * When the reference count is greater than zero, the cell is considered active,
     * and must be subscribed to its dependencies and call [updateValue] whenever
     * the cell's value semantically changes.
     */
    private val refCount: Int
        get() = observerCount + pinCount

    final override fun sampleOldValue(): ValueT = when (val currentCachedValue = this.currentCachedValue) {
        null -> computeValue()
        else -> currentCachedValue.value
    }

    final override fun onFirstObserverAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        if (pinCount == 0) {
            // If the cell is not currently pinned, we have to activate if we got the first
            // observer
            activate(
                rewiringContext = rewiringContext,
            )
        }
    }

    final override fun onLastObserverRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        if (pinCount == 0) {
            // If the cell is not currently pinned, we have to deactivate if we
            // lost the last observer
            deactivate(
                rewiringContext = rewiringContext,
            )
        }
    }

    final override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Pin {
        ++pinCount

        if (pinCount == 1) {
            initCache(
                rewiringContext = rewiringContext,
            )
        }

        if (observerCount == 0) {
            activate(
                rewiringContext = rewiringContext,
            )
        }

        return object : Pin {
            private var wasUnpinned = false

            override fun unpin(
                rewiringContext: Transaction.RewiringContext,
            ) {
                if (wasUnpinned) {
                    throw IllegalStateException("The pin has already been unpinned")
                }

                --pinCount

                if (observerCount == 0) {
                    deactivate(
                        rewiringContext = rewiringContext,
                    )
                }

                if (pinCount == 0) {
                    dropCache(
                        rewiringContext = rewiringContext,
                    )
                }

                wasUnpinned = true
            }
        }
    }

    private fun initCache(
        rewiringContext: Transaction.RewiringContext,
    ) {
        currentCachedValue = CachedValue(
            value = computeValue(),
        )
    }

    private fun dropCache(
        rewiringContext: Transaction.RewiringContext,
    ) {
        currentCachedValue = null
    }

    final override fun storeNewValue(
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
    }

    /**
     * Compute the cell's current (old) value.
     */
    protected abstract fun computeValue(): ValueT

    /**
     * Activate the cell.
     *
     * When the cell is active, it must be subscribed to its dependencies and
     * call [updateValue] whenever the cell's value semantically changes.
     */
    protected abstract fun activate(
        rewiringContext: Transaction.RewiringContext,
    )

    /**
     * Deactivate the cell.
     *
     * When the cell is inactive, it should not be subscribed to its dependencies
     * or call [updateValue] in order to limit resource usage.
     */
    protected abstract fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    )
}

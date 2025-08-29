package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Pin
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import kotlin.jvm.JvmInline

internal abstract class StatelessCellImplAlt<
        ValueT,
        DependencyBundleT,
        >(
    initialDependencyBundle: DependencyBundleT,
) : CellImpl<ValueT>() {
    sealed interface Mode<DependencyBundleT>

    interface UpdateProcess<DependencyBundleT> {
        fun stopUpdating(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundleT
    }

    @JvmInline
    value class CachedValue<ValueT>(
        val value: ValueT,
    )

    @JvmInline
    value class InactiveMode<DependencyBundleT>(
        val dependencyBundle: DependencyBundleT,
    ) : Mode<DependencyBundleT>

    @JvmInline
    value class ActiveMode<DependencyBundleT>(
        val updateProcess: UpdateProcess<DependencyBundleT>,
    ) : Mode<DependencyBundleT>

    private var currentMode: Mode<DependencyBundleT> = InactiveMode(
        dependencyBundle = initialDependencyBundle,
    )

    private var pinCount = 0

    private var currentCachedValue: CachedValue<ValueT>? = null

    final override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Pin {
        ++pinCount

        if (pinCount == 1) {
            initCache(
                rewiringContext = rewiringContext,
            )

            if (observerCount == 0) {
                activate(
                    rewiringContext = rewiringContext,
                )
            }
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

                if (pinCount == 0) {
                    dropCache(
                        rewiringContext = rewiringContext,
                    )

                    if (observerCount == 0) {
                        deactivate(
                            rewiringContext = rewiringContext,
                        )
                    }
                }

                wasUnpinned = true
            }
        }
    }

    final override fun sampleOldValue(): ValueT = when (val currentCachedValue = this.currentCachedValue) {
        null -> computeValue()
        else -> currentCachedValue.value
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

    final override fun onFirstObserverAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
        if (pinCount == 0) {
            initCache(
                rewiringContext = rewiringContext,
            )
        }

        activate(
            rewiringContext = rewiringContext,
        )
    }

    final override fun onLastObserverRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
        deactivate(
            rewiringContext = rewiringContext,
        )

        if (pinCount == 0) {
            dropCache(
                rewiringContext = rewiringContext,
            )
        }
    }

    private fun initCache(
        @Suppress("unused") rewiringContext: Transaction.RewiringContext,
    ) {
        currentCachedValue = CachedValue(
            value = computeValue(),
        )
    }

    private fun dropCache(
        @Suppress("unused") rewiringContext: Transaction.RewiringContext,
    ) {
        currentCachedValue = null
    }

    private fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessCellImplAlt.currentMode as? InactiveMode<DependencyBundleT>
            ?: throw AssertionError("The cell is not inactive")

        this.currentMode = ActiveMode(
            startUpdateProcess(
                rewiringContext = rewiringContext,
                dependencyBundle = currentMode.dependencyBundle,
            )
        )
    }

    private fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessCellImplAlt.currentMode as? ActiveMode<DependencyBundleT>
            ?: throw AssertionError("The cell is not active")

        this.currentMode = InactiveMode(
            dependencyBundle = currentMode.updateProcess.stopUpdating(
                rewiringContext = rewiringContext,
            ),
        )
    }

    /**
     * Compute the cell's current (old) value.
     */
    protected abstract fun computeValue(): ValueT

    abstract fun startUpdateProcess(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundleT,
    ): UpdateProcess<DependencyBundleT>
}

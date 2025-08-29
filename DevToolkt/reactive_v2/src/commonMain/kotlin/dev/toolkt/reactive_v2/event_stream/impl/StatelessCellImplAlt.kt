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
    sealed interface Mode<DependencyBundleT, ValueT>

    interface UpdateProcess<DependencyBundleT, ValueT> {
        fun stopUpdating(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundleT

        fun computeValueActively(): ValueT

        fun getNewValuesActively(): EventStreamImpl<ValueT>
    }

    @JvmInline
    value class CachedValue<ValueT>(
        val value: ValueT,
    )

    @JvmInline
    value class InactiveMode<DependencyBundleT, ValueT>(
        val dependencyBundle: DependencyBundleT,
    ) : Mode<DependencyBundleT, ValueT>

    @JvmInline
    value class ActiveMode<DependencyBundleT, ValueT>(
        val updateProcess: UpdateProcess<DependencyBundleT, ValueT>,
    ) : Mode<DependencyBundleT, ValueT>

    private var currentMode: Mode<DependencyBundleT, ValueT> = InactiveMode(
        dependencyBundle = initialDependencyBundle,
    )

    private var pinCount = 0

    private var currentCachedValue: CachedValue<ValueT>? = null

    final override val newValues: EventStreamImpl<ValueT>
        get() = super.newValues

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
        null -> when (val currentMode = currentMode) {
            is ActiveMode<DependencyBundleT, ValueT> -> currentMode.updateProcess.computeValueActively()

            is InactiveMode<DependencyBundleT, ValueT> -> computeValuePassively(
                dependencyBundle = currentMode.dependencyBundle,
            )
        }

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

    private fun computeValue(): ValueT = when (val currentMode = currentMode) {
        is ActiveMode<DependencyBundleT, ValueT> -> currentMode.updateProcess.computeValueActively()

        is InactiveMode<DependencyBundleT, ValueT> -> computeValuePassively(
            dependencyBundle = currentMode.dependencyBundle,
        )
    }

    private fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessCellImplAlt.currentMode as? InactiveMode<DependencyBundleT, ValueT>
            ?: throw AssertionError("The cell is not inactive")

        this.currentMode = ActiveMode(
            startUpdating(
                rewiringContext = rewiringContext,
                dependencyBundle = currentMode.dependencyBundle,
            )
        )
    }

    private fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        val currentMode = this@StatelessCellImplAlt.currentMode as? ActiveMode<DependencyBundleT, ValueT>
            ?: throw AssertionError("The cell is not active")

        this.currentMode = InactiveMode(
            dependencyBundle = currentMode.updateProcess.stopUpdating(
                rewiringContext = rewiringContext,
            ),
        )
    }

    protected abstract fun computeValuePassively(
        dependencyBundle: DependencyBundleT,
    ): ValueT

    protected abstract fun getNewValuesPassively(
        dependencyBundle: DependencyBundleT,
    ): EventStreamImpl<ValueT>

    protected abstract fun startUpdating(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundleT,
    ): UpdateProcess<DependencyBundleT, ValueT>
}

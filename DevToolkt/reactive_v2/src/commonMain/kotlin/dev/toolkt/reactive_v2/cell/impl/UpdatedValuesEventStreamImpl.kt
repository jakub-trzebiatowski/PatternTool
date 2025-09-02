package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.StatelessEventStreamImpl
import kotlin.jvm.JvmInline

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
    sourceCell: CellImpl<ValueT>,
) : StatelessEventStreamImpl<
        /* EventT = */ ValueT,
        /* DependencyBundleT = */ UpdatedValuesEventStreamImpl.DependencyBundle<ValueT>,
        >(
    initialDependencyBundle = DependencyBundle(
        sourceCell = sourceCell,
    ),
) {
    @JvmInline
    value class DependencyBundle<ValueT>(
        val sourceCell: CellImpl<ValueT>,
    )

    override fun startNotifying(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<ValueT>,
    ): NotificationProcess<DependencyBundle<ValueT>> = object : NotificationProcess<DependencyBundle<ValueT>> {
        private val sourceEventStreamSubscription = dependencyBundle.sourceCell.observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<ValueT>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    valueUpdate: CellImpl.ValueUpdate<ValueT>?,
                    isFreezing: Boolean,
                ) {
                    notifySubscribers(
                        propagationContext = propagationContext,
                        eventOccurrence = valueUpdate?.asEventOccurrence,
                        isTerminating = isFreezing,
                    )
                }
            },
        )

        override fun stopNotifying(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundle<ValueT> {
            val sourceCell = sourceEventStreamSubscription.unobserve(
                rewiringContext = rewiringContext,
            )

            return DependencyBundle(
                sourceCell = sourceCell,
            )
        }
    }
}

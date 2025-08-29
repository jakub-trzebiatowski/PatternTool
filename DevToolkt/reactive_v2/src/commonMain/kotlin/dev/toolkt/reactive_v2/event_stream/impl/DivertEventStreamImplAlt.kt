package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.cell.impl.Observation
import dev.toolkt.reactive_v2.cell.impl.Observer
import dev.toolkt.reactive_v2.event_stream.EventStream
import kotlin.jvm.JvmInline

internal class DivertEventStreamImplAlt<EventT> private constructor(
    outerCell: CellImpl<EventStream<EventT>>,
) : StatelessEventStreamImplAlt<
        /* EventT = */ EventT,
        /* DependencyBundleT = */ DivertEventStreamImplAlt.DependencyBundle<EventT>,
        /* SubscriptionBundleT = */ DivertEventStreamImplAlt.SubscriptionBundle<EventT>,
        >(
    DependencyBundle(
        outerCell = outerCell,
    )
) {
    @JvmInline
    value class DependencyBundle<EventT>(
        val outerCell: CellImpl<EventStream<EventT>>,
    )

    @JvmInline
    value class SubscriptionBundle<EventT>(
        val outerCellObservation: Observation<EventStream<EventT>>,
    )

    override fun subscribeToDependencies(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DivertEventStreamImplAlt.DependencyBundle<EventT>,
    ): DivertEventStreamImplAlt.SubscriptionBundle<EventT> = DivertEventStreamImplAlt.SubscriptionBundle(
        dependencyBundle.outerCell.observe(
            rewiringContext = rewiringContext,
            object : Observer<EventStream<EventT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: EventStream<EventT>,
                ) {
                    TODO("Not yet implemented")
                }
            },
        )
    )

    override fun captureDependencies(
        rewiringContext: Transaction.RewiringContext,
        subscriptionBundle: DivertEventStreamImplAlt.SubscriptionBundle<EventT>,
    ): DivertEventStreamImplAlt.DependencyBundle<EventT> = DivertEventStreamImplAlt.DependencyBundle<EventT>(
        outerCell = subscriptionBundle.outerCellObservation.linkedOrigin,
    )
}

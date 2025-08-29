package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.cell.impl.Observer
import dev.toolkt.reactive_v2.event_stream.EventStream
import kotlin.jvm.JvmInline

internal class DivertEventStreamImplAlt<EventT> private constructor(
    outerCell: CellImpl<EventStream<EventT>>,
) : StatelessEventStreamImplAlt<
        /* EventT = */ EventT,
        /* DependencyBundleT = */ DivertEventStreamImplAlt.DependencyBundle<EventT>,
        >(
    DependencyBundle(
        outerCell = outerCell,
    )
) {
    @JvmInline
    value class DependencyBundle<EventT>(
        val outerCell: CellImpl<EventStream<EventT>>,
    )

    override fun resume(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<EventT>,
    ): NotificationProcess<DependencyBundle<EventT>> = object : NotificationProcess<DependencyBundle<EventT>> {
        private val outerCellObservation = dependencyBundle.outerCell.observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<EventStream<EventT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: EventStream<EventT>,
                ) {
                    TODO("Not yet implemented")
                }
            },
        )

        override fun pause(): DependencyBundle<EventT> = DependencyBundle(
            outerCell = outerCellObservation.linkedOrigin,
        )
    }
}

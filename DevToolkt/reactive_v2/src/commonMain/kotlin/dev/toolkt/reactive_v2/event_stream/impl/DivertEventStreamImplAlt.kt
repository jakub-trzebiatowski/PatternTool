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
    initialDependencyBundle = DependencyBundle(
        outerCell = outerCell,
    ),
) {
    @JvmInline
    value class DependencyBundle<EventT>(
        val outerCell: CellImpl<EventStream<EventT>>,
    )

    override fun startNotifying(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<EventT>,
    ): NotificationProcess<DependencyBundle<EventT>> = object : NotificationProcess<DependencyBundle<EventT>> {
        private val outerCellObservation = dependencyBundle.outerCell.observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<EventStream<EventT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: EventStream<EventT>,
                    isFreezing: Boolean,
                ) {
                    val newInnerEventStream = newValue.impl

                    propagationContext.enqueueRewiring { rewiringContext ->
                        innerEventStreamSubscription.unsubscribe(
                            rewiringContext = rewiringContext,
                        )

                        innerEventStreamSubscription = subscribeToInnerEventStream(
                            rewiringContext = rewiringContext,
                            innerEventStream = newInnerEventStream,
                        )
                    }
                }
            },
        )

        private var innerEventStreamSubscription = subscribeToInnerEventStream(
            rewiringContext = rewiringContext,
            innerEventStream = dependencyBundle.outerCell.sampleOldValue().impl,
        )

        private fun subscribeToInnerEventStream(
            rewiringContext: Transaction.RewiringContext,
            innerEventStream: EventStreamImpl<EventT>,
        ): Subscription<EventT> = innerEventStream.subscribe(
            rewiringContext = rewiringContext,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    event: EventT,
                ) {
                    notifySubscribers(
                        propagationContext = propagationContext,
                        event = event,
                    )
                }
            },
        )

        override fun stopNotifying(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundle<EventT> {
            val outerCell = outerCellObservation.unobserve(
                rewiringContext = rewiringContext,
            )

            return DependencyBundle(
                outerCell = outerCell,
            )
        }
    }
}

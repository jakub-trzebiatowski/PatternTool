package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.cell.impl.Observer
import dev.toolkt.reactive_v2.event_stream.ProperEventStream
import dev.toolkt.reactive_v2.event_stream.impl
import kotlin.jvm.JvmInline

internal class DivertEventStreamImplAlt<EventT> private constructor(
    outerCell: CellImpl<ProperEventStream<EventT>>,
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
        val outerCell: CellImpl<ProperEventStream<EventT>>,
    )

    override fun startNotifying(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<EventT>,
    ): NotificationProcess<DependencyBundle<EventT>> = object : NotificationProcess<DependencyBundle<EventT>> {
        private val outerCellObservation = dependencyBundle.outerCell.observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<ProperEventStream<EventT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    valueUpdate: CellImpl.ValueUpdate<ProperEventStream<EventT>>?,
                    isFreezing: Boolean,
                ) {
                    val newInnerEventStream = valueUpdate?.newValue?.impl?.resolve() //TODO: resolve

                    val effectiveNewInnerEventStream = newInnerEventStream ?: getInnerEventStreamActively()

                    val shouldTerminate = isFreezing && effectiveNewInnerEventStream.isTerminated

                    if (shouldTerminate) {
                        notifySubscribers(
                            propagationContext = propagationContext,
                            eventOccurrence = null,
                            isTerminating = true,
                        )
                    }

                    propagationContext.enqueueRewiring { rewiringContext ->
//                        innerEventStreamSubscription.unsubscribe(
//                            rewiringContext = rewiringContext,
//                        )

                        if (isFreezing) {
                            if (effectiveNewInnerEventStream.isTerminated) {
                                terminate(
                                    rewiringContext = rewiringContext,
                                )
                            } else {
                                divertTo(
                                    rewiringContext = rewiringContext,
                                    successorEventStream = effectiveNewInnerEventStream,
                                )
                            }
                        } else {
                            innerEventStreamSubscription = subscribeToInnerEventStream(
                                rewiringContext = rewiringContext,
                                innerEventStream = newInnerEventStream!!, // It should be non-null at this point!
                            )
                        }
                    }
                }
            },
        )

        private var innerEventStreamSubscription = subscribeToInnerEventStream(
            rewiringContext = rewiringContext,
            innerEventStream = dependencyBundle.outerCell.sampleOldValue().impl,
        )

        private fun getInnerEventStreamActively(): EventStreamImpl<EventT> = innerEventStreamSubscription.linkedOrigin

        private fun getOuterCellActively(): CellImpl<ProperEventStream<EventT>> = outerCellObservation.linkedOrigin

        private fun subscribeToInnerEventStream(
            rewiringContext: Transaction.RewiringContext,
            innerEventStream: EventStreamImpl<EventT>,
        ): Subscription<EventT> = innerEventStream.subscribe(
            rewiringContext = rewiringContext,
            subscriber = object : Subscriber<EventT>() {
                override fun handleEvent(
                    propagationContext: Transaction.PropagationContext,
                    eventOccurrence: EventOccurrence<EventT>?,
                    isTerminating: Boolean,
                ) {
                    val outerCell = getOuterCellActively()

                    val shouldTerminate = isTerminating && outerCell.isFrozen

                    if (shouldTerminate) {
                        notifySubscribers(
                            propagationContext = propagationContext,
                            eventOccurrence = null,
                            isTerminating = true,
                        )

                        propagationContext.enqueueRewiring { rewiringContext ->
                            terminate(
                                rewiringContext = rewiringContext,
                            )
                        }
                    }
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

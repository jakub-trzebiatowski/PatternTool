package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v3.event_stream.impl.WeakSubscriber
import dev.toolkt.reactive_v3.event_stream.impl.subscribe
import dev.toolkt.reactive_v3.event_stream.impl.unsubscribe
import dev.toolkt.reactive_v3.globalFinalizationRegistry

internal class StatefulCellImpl<ValueT> private constructor(
    initialValue: ValueT,
    takenValues: EventStreamImpl<ValueT>,
) : CellImpl<ValueT>() {
    companion object {
        fun <ValueT> construct(
            propagationContext: Transaction.PropagationContext,
            initialValue: ValueT,
            takenValues: EventStreamImpl<ValueT>,
        ): StatefulCellImpl<ValueT> = StatefulCellImpl(
            initialValue = initialValue,
            takenValues = takenValues,
        ).apply {
            val takenValuesSubscription = EventStreamImpl.ManagedSubscription(
                initialOrigin = takenValues,
                subscriber = object : WeakSubscriber<StatefulCellImpl<ValueT>, ValueT>(
                    target = this,
                ) {
                    override fun handleEvent(
                        propagationContext: Transaction.PropagationContext,
                        target: StatefulCellImpl<ValueT>,
                        eventOccurrence: EventStreamImpl.EventOccurrence<ValueT>?,
                        isTerminating: Boolean,
                    ) {
                        val self = target

                        self.updateValue(
                            propagationContext = propagationContext,
                            valueUpdate = eventOccurrence?.asValueUpdate,
                            isFreezing = isTerminating,
                        )
                    }
                },
            )

            propagationContext.enqueueRewiring { rewiringContext ->
                takenValuesSubscription.subscribe(
                    rewiringContext = rewiringContext,
                )

                // TODO: Unregister when terminated?
                globalFinalizationRegistry.register(
                    target = this,
                ) {
                    Transaction.propagate { propagationContext ->
                        propagationContext.enqueueRewiring { rewiringContext ->
                            takenValuesSubscription.unsubscribe(
                                rewiringContext = rewiringContext,
                            )
                        }
                    }
                }
            }
        }
    }

    private var _currentValue: ValueT = initialValue

    private val takenValuesSubscription = takenValues.bindSubscriber(
        subscriber = object : WeakSubscriber<StatefulCellImpl<ValueT>, ValueT>(
            target = this,
        ) {
            override fun handleEvent(
                propagationContext: Transaction.PropagationContext,
                target: StatefulCellImpl<ValueT>,
                eventOccurrence: EventStreamImpl.EventOccurrence<ValueT>?,
                isTerminating: Boolean,
            ) {
                val self = target

                self.updateValue(
                    propagationContext = propagationContext,
                    valueUpdate = eventOccurrence?.let {
                        ValueUpdate(
                            newValue = it.event,
                        )
                    },
                    isFreezing = isTerminating,
                )
            }
        },
    )

    override fun sampleOldValue(): ValueT = _currentValue

    override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Nothing? = null

    private val takenValues: EventStreamImpl<ValueT>
        get() = takenValuesSubscription.linkedOrigin

    override fun resolve(): CellImpl<ValueT> = when {
        takenValues.isTerminated -> ConstCellImpl(
            constValue = _currentValue,
        )

        else -> this
    }

    override val isFrozen: Boolean
        get() = takenValues.isTerminated

    override val newValues: EventStreamImpl<ValueT>
        get() = takenValues

    override fun storeNewValue(
        propagationContext: Transaction.PropagationContext,
        newValue: ValueT,
    ) {
        _currentValue = newValue
    }

    private fun initialize(
        rewiringContext: Transaction.RewiringContext,
    ) {
        takenValuesSubscription.subscribe(
            rewiringContext = rewiringContext,
        )


        // TODO: Unsubscribe when this cell is collected
    }
}

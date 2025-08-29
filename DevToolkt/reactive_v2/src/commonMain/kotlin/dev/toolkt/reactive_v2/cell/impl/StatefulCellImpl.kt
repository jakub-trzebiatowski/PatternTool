package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.WeakSubscriber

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
            propagationContext.enqueueRewiring { rewiringContext ->
                initialize(
                    rewiringContext = rewiringContext,
                )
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
                event: ValueT,
            ) {
                val self = target

                self.updateValue(
                    propagationContext = propagationContext,
                    newValue = event,
                )
            }
        },
    )

    override fun sampleOldValue(): ValueT = _currentValue

    override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Nothing? = null

    override val newValues: EventStreamImpl<ValueT>
        get() = takenValuesSubscription.linkedOrigin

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

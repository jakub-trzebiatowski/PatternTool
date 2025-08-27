package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.Subscriber
import dev.toolkt.reactive_v2.event_stream.Subscription

internal class StatefulCellImpl<ValueT>(
    initialValue: ValueT,
    private val takenValuesSubscription: Subscription<ValueT>,
) : CellImpl<ValueT>() {
    class NewValuesEventStreamImpl<ValueT>(
        private val statefulCell: StatefulCellImpl<ValueT>,
    ) : EventStreamImpl<ValueT>() {
        override fun onFirstSubscriberAdded(context: Transaction.RewiringContext) {
            TODO("Not yet implemented")
        }

        override fun onLastSubscriberRemoved(context: Transaction.RewiringContext) {
            TODO("Not yet implemented")
        }
    }

    companion object {
        fun <ValueT> construct(
            context: Transaction.RewiringContext,
            initialValue: ValueT,
            takenValues: EventStreamImpl<ValueT>,
        ): StatefulCellImpl<ValueT> {
            StatefulCellImpl(
                initialValue = initialValue,
                takenValuesSubscription = TODO(),
            ).apply {

            }

            takenValues.subscribe(
                context = context,
                subscriber = object : Subscriber<ValueT>() {
                    override fun handleEvent(
                        event: ValueT,
                    ) {


                    }
                },
            )

            TODO()
        }
    }

    private var _currentValue: ValueT = initialValue

    private val takenValues: EventStreamImpl<ValueT>
        get() = takenValuesSubscription.linkedOrigin

    override fun pin(context: Transaction.RewiringContext): Nothing? = null

    override val newValues: EventStreamImpl<ValueT>
        get() = takenValues

    override fun onFirstObserverAdded(
        context: Transaction.RewiringContext,
    ) {
    }

    override fun onLastObserverRemoved(
        context: Transaction.RewiringContext,
    ) {
    }
}

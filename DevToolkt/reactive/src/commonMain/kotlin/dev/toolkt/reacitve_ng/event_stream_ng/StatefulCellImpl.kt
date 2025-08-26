package dev.toolkt.reacitve_ng.event_stream_ng

internal class StatefulCellImpl<ValueT>(
    initialValue: ValueT,
    private val takenValuesSubscription: SubscriptionNg<ValueT>,
) : CellImpl<ValueT>() {
    class NewValuesEventStreamImpl<ValueT>(
        private val statefulCell: StatefulCellImpl<ValueT>,
    ) : EventStreamImpl<ValueT>() {
        override fun onFirstSubscriberAdded() {
            TODO("Not yet implemented")
        }

        override fun onLastSubscriberRemoved() {
            TODO("Not yet implemented")
        }
    }

    companion object {
        fun <ValueT> construct(
            initialValue: ValueT,
            takenValues: EventStreamImpl<ValueT>,
        ): StatefulCellImpl<ValueT> {
            StatefulCellImpl(
                initialValue,
            ).apply {

            }

            takenValues.subscribe(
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

    override fun pin(): Nothing? = null

    override val newValues: EventStreamImpl<ValueT>
        get() = takenValues

    override fun onFirstObserverAdded() {
    }

    override fun onLastObserverRemoved() {
    }
}

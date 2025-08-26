package dev.toolkt.reacitve_ng.event_stream_ng

class StatefulCellImpl<ValueT>(
    initialValue: ValueT,
    private val takenValuesSubscriptionLink: SubscriptionLink<ValueT>,
) : CellImpl<ValueT>() {
    class NewValuesEventStreamImpl<ValueT>(
        private val statefulCell: StatefulCellImpl<ValueT>,
    ) : EventStreamImpl<ValueT>() {
        override fun subscribe(
            listener: LinkedListener<ValueT>,
        ): SubscriptionLink<ValueT> {
            TODO("Not yet implemented")
        }

        override fun onResumed() {
            TODO("Not yet implemented")
        }

        override fun onPaused() {
            TODO("Not yet implemented")
        }

    }

    companion object {
        fun <ValueT> construct(
            initialValue: ValueT,
            takenValues: EventStreamImpl<ValueT>,
        ): StatefulCellImpl<ValueT> {
            TODO()
        }
    }

    private val takenValues: EventStreamImpl<ValueT>
        get() = takenValuesSubscriptionLink.currentSource

    override fun observe(
        observer: LinkedObserver<ValueT>,
    ): ObservationLink<ValueT> {
        val subscriptionLink = takenValues.subscribe(
            listener = object : LinkedListener<ValueT>() {
                override fun handle(event: ValueT) {
                    observer.handleUpdate(newValue = event)
                }
            },
        )

        return object : ObservationLink<ValueT> {
            override val currentSource: CellImpl<ValueT>
                get() = this@StatefulCellImpl

            override fun unobserve(): CellImpl<ValueT> {
                subscriptionLink.unsubscribe()

                return this@StatefulCellImpl
            }
        }
    }

    override fun pin(): Nothing? = null

    override val newValues: EventStreamImpl<ValueT>
        get() = takenValues
}

package dev.toolkt.reacitve_ng.event_stream_ng

abstract class CellImpl<ValueT> {
    internal class NewValuesEventStreamImpl<ValueT>(
        source: CellImpl<ValueT>,
    ) : StatelessEventStreamImpl<
            ValueT,
            NewValuesEventStreamImpl.NewValuesIdleMode<ValueT>,
            NewValuesEventStreamImpl.NewValuesLiveMode<ValueT>,
            >(
        initialMode = NewValuesIdleMode(
            source = source,
        )
    ) {
        data class NewValuesIdleMode<ValueT>(
            val source: CellImpl<ValueT>,
        ) : StatelessEventStreamImpl.IdleMode

        data class NewValuesLiveMode<EventT>(
            val sourceObservation: ObservationLink<EventT>,
        ) : StatelessEventStreamImpl.LiveMode

        override fun enterIdleMode(
            previousState: NewValuesLiveMode<ValueT>,
        ): NewValuesIdleMode<ValueT> = NewValuesIdleMode(
            source = previousState.sourceObservation.unobserve(),
        )

        override fun enterLiveMode(
            previousState: NewValuesIdleMode<ValueT>,
        ): NewValuesLiveMode<ValueT> = NewValuesLiveMode(
            sourceObservation = previousState.source.observe(
                observer = object : LinkedObserver<ValueT>() {
                    override fun handleUpdate(newValue: ValueT) {
                        publishEvent(
                            event = newValue,
                        )
                    }
                },
            ),
        )
    }

    // TODO: Split to `observe` and `observeDirectly`, make `observeDirectly` protected, add `successor` abstract property (?)
    internal abstract fun observe(
        observer: LinkedObserver<ValueT>,
    ): ObservationLink<ValueT>

    internal abstract fun pin(): PinLink?

    abstract val newValues: EventStreamImpl<ValueT>

//    protected fun takeNewValue(
//        newValue: ValueT,
//    ) {
//        TODO()
//    }
}

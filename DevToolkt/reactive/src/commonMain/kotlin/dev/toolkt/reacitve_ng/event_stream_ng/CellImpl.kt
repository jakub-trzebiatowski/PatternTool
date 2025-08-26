package dev.toolkt.reacitve_ng.event_stream_ng

abstract class CellImpl<ValueT> {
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

package dev.toolkt.reacitve_ng.event_stream_ng

abstract class CellImpl<ValueT> {
    /**
     * A straightforward event stream implementation that emits the updated (new)
     * values of this cell whenever it updates.
     *
     * While this implementation should always be correct and have a slight
     * performance benefit (it reuses the new value computed by the cell),
     * it always keeps a strong reference to the original cell, which might
     * keep it (and its dependencies) non-collectible.
     */
    internal class UpdatedValuesEventStreamImpl<ValueT>(
        source: CellImpl<ValueT>,
    ) : StatelessEventStreamImpl<
            ValueT,
            UpdatedValuesEventStreamImpl.NewValuesIdleMode<ValueT>,
            UpdatedValuesEventStreamImpl.NewValuesLiveMode<ValueT>,
            >(
        initialMode = NewValuesIdleMode(
            source = source,
        )
    ) {
        data class NewValuesIdleMode<ValueT>(
            val source: CellImpl<ValueT>,
        ) : IdleMode

        data class NewValuesLiveMode<EventT>(
            val sourceObservation: ObservationLink<EventT>,
        ) : LiveMode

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

    /**
     * An event stream that emits the updated (new) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly better
     * performance than [newValues] (as it always uses the updated value computed
     * by the cell itself), but might result in  a slightly higher memory usage
     * (as it keeps the original cell and its dependencies alive).
     */
    val updatedValues: EventStreamImpl<ValueT>
        get() = UpdatedValuesEventStreamImpl(
            source = this,
        )

    /**
     * An event stream that emits the new (updated) values of this cell whenever
     * it updates.
     *
     * The returned stream is certain circumstances has slightly worse
     * performance than [updatedValues] (as it might need to compute the new value
     * on its own), but might result in a slightly lower memory usage
     * (as it doesn't keep the original cell and its cell dependencies alive).
     *
     * When the particular cell implementation doesn't have a possibility not
     * to keep its dependencies alive (as it relies on its cell dependencies
     * values to compute its new value), this stream might be equivalent to the
     * one returned by [updatedValues].
     *
     * When the particular cell implementation is forced to keep its cell
     * dependencies alive (as it relies on its cell dependencies values to
     * compute its new value), this stream might be equivalent to the one
     * returned by [updatedValues].
     */
    open val newValues: EventStreamImpl<ValueT>
        get() = updatedValues

//    protected fun takeNewValue(
//        newValue: ValueT,
//    ) {
//        TODO()
//    }
}

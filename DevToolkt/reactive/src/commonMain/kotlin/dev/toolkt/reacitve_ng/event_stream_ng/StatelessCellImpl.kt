package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf

internal abstract class StatelessCellImpl<
        ValueT,
        IdleStateT : StatelessCellImpl.IdleState,
        ActiveStateT : StatelessCellImpl.ActiveState,
        >(
    initialState: IdleStateT,
) : CellImpl<ValueT>() {
    // TODO: Rename to `Mode`? "stateless" and "state" don't go well together :(
    internal interface State

    internal interface ActiveState : State

    internal interface IdleState : State

    // TODO: Merge "stateless" and "stateful" observations
    // Rename to "observation" ?
    class StatelessObservationLink<ValueT>(
        private val observer: LinkedObserver<ValueT>,
        initialSource: StatelessCellImpl<ValueT, *, *>,
    ) : ObservationLink<ValueT> {
        private var _currentSource: StatelessCellImpl<ValueT, *, *> = initialSource

        override val currentSource: StatelessCellImpl<ValueT, *, *>
            get() = _currentSource

        fun relink(
            newSource: StatelessCellImpl<ValueT, *, *>,
        ) {
            _currentSource = newSource
        }

        override fun unobserve(): CellImpl<ValueT> {
            val currentSource = this.currentSource

            currentSource.observers.remove(observer)

            currentSource.enterIdleStateIfUnreferenced()

            return currentSource
        }
    }

    class NewValuesEventStreamImpl<ValueT>(
        source: CellImpl<ValueT>,
    ) : StatelessEventStreamImpl<
            ValueT,
            NewValuesEventStreamImpl.NewValuesIdleState<ValueT>,
            NewValuesEventStreamImpl.NewValuesActiveState<ValueT>,
            >(
        initialState = NewValuesIdleState(
            source = source,
        )
    ) {
        data class NewValuesIdleState<ValueT>(
            val source: CellImpl<ValueT>,
        ) : StatelessEventStreamImpl.IdleState

        data class NewValuesActiveState<EventT>(
            val sourceObservation: ObservationLink<EventT>,
        ) : StatelessEventStreamImpl.ActiveState

        override fun enterIdleState(
            previousState: NewValuesActiveState<ValueT>,
        ): NewValuesIdleState<ValueT> = NewValuesIdleState(
            source = previousState.sourceObservation.unobserve(),
        )

        override fun enterActiveState(
            previousState: NewValuesIdleState<ValueT>,
        ): NewValuesActiveState<ValueT> = NewValuesActiveState(
            sourceObservation = previousState.source.observe(
                observer = object : LinkedObserver<ValueT>() {
                    override fun handle(newValue: ValueT) {
                        publishEvent(
                            event = newValue,
                        )
                    }
                },
            ),
        )
    }

    private var currentState: State = initialState

    /**
     * The pin count measures how many dependents request to keep the value of
     * this cell quickly accessible.
     *
     * When the pin count is zero, the value doesn't need to be kept in memory,
     * and can be recomputed on demand.
     *
     * When the pin count is greater than zero, the value must be kept in memory
     * and kept up to date.
     */
    private var pinCount = 0

    /**
     * Observers are delegates from the dependents that are interested in being
     * notified when the value of this cell changes.
     */
    // FIXME: Store observations, so they can be relinked
    // TODO: Move to `CellImpl` and add `onFirstObserverAdded` / `onLastObserverRemoved` hooks
    private val observers: PlatformNativeSet<LinkedObserver<ValueT>> by lazy {
        platformNativeSetOf()
    }

    private val observerCount: Int
        get() = observers.size

    /**
     * The reference count is the sum of the pin count and the number of observers.
     *
     * When the reference count is zero, the cell can be considered inactive,
     * and doesn't need to be subscribed to its dependencies.
     *
     * When the reference count is greater than zero, the cell is considered active,
     * and needs to be subscribed to its dependencies.
     */
    private val refCount: Int
        get() = observerCount + pinCount

    override fun observe(
        observer: LinkedObserver<ValueT>,
    ): ObservationLink<ValueT> {
        observers.add(observer)

        enterActiveStateIfIdle()

        return StatelessObservationLink(
            observer = observer,
            initialSource = this,
        )
    }

    @Suppress("UNCHECKED_CAST")
    private fun enterActiveStateIfIdle() {
        val currentState = this.currentState

        if (currentState is IdleState) {
            this.currentState = enterActiveState(
                currentState as IdleStateT,
            )
        }
    }

    private fun enterIdleStateIfUnreferenced() {
        if (currentState !is ActiveState) {
            throw IllegalStateException("Alternating stream is not in the active state")
        }

        if (refCount == 0) {
            this.currentState = enterIdleState(
                @Suppress("UNCHECKED_CAST") (currentState as ActiveStateT),
            )
        }
    }

    override fun pin(): PinLink {
        ++pinCount

        enterActiveStateIfIdle()

        return object : PinLink {
            private var wasUnpinned = false

            override fun unpin() {
                if (wasUnpinned) {
                    throw IllegalStateException("PinLink has already been unpinned")
                }

                --pinCount

                enterIdleStateIfUnreferenced()

                wasUnpinned = true
            }
        }
    }

    override val newValues: EventStreamImpl<ValueT>
        get() = TODO()

    abstract fun enterIdleState(
        previousState: ActiveStateT,
    ): IdleStateT

    abstract fun enterActiveState(
        previousState: IdleStateT,
    ): ActiveStateT
}

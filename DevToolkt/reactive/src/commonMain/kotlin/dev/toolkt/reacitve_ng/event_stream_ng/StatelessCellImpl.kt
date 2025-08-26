package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf

internal abstract class StatelessCellImpl<
        ValueT,
        InertModeT : StatelessCellImpl.InertMode,
        ActiveModeT : StatelessCellImpl.ActiveMode,
        >(
    initialMode: InertModeT,
) : CellImpl<ValueT>() {
    /**
     * The mode of the cell is its internal state determining whether it needs to
     * observe its dependencies or not.
     */
    internal interface Mode

    /**
     * The mode when the cell doesn't need to observe its dependencies,
     * either because it doesn't need to maintain its value or because it has
     * no observers on its own.
     *
     * This mode doesn't imply that the cell value doesn't (semantically) change,
     * it just means that this object doesn't need to be actively aware of that.
     * The value might be computed on demand.
     */
    internal interface InertMode : Mode

    /**
     * The mode when the cell needs to observe its dependencies to keep its value
     * up to date or because it notifies its observers about value updates.
     *
     * This mode doesn't imply that the cell value really changes, it just means
     * that this cell is actively waiting for potential updates.
     *
     * This mode doesn't imply that this cell maintains its value, as it might
     * be only notifying its observers about value updates. The value might be
     * computed on demand.
     *
     * This mode doesn't imply that this cell has observers, as it might be only
     * maintaining its value.
     */
    internal interface ActiveMode : Mode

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


    private var _currentMode: Mode = initialMode

    protected val currentMode: Mode
        get() = _currentMode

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
        val currentState = this._currentMode

        if (currentState is InertMode) {
            this._currentMode = enterActiveMode(
                currentState as InertModeT,
            )
        }
    }

    private fun enterIdleStateIfUnreferenced() {
        if (_currentMode !is ActiveMode) {
            throw IllegalStateException("Alternating stream is not in the active state")
        }

        if (refCount == 0) {
            this._currentMode = enterInertMode(
                @Suppress("UNCHECKED_CAST") (_currentMode as ActiveModeT),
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

    abstract fun enterInertMode(
        previousState: ActiveModeT,
    ): InertModeT

    abstract fun enterActiveMode(
        previousState: InertModeT,
    ): ActiveModeT
}

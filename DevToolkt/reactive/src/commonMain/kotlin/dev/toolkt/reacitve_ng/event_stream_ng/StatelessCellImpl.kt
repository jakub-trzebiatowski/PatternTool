package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf

internal abstract class StatelessCellImpl<
        /**
         * The type of values stored in the cell.
         */
        ValueT,
        /**
         * The mode of the cell is its internal state determining whether it needs to
         * observe its dependencies or not.
         */
        ModeT,
        /**
         * The mode when the cell doesn't need to observe its dependencies,
         * either because it doesn't need to maintain its value or because it has
         * no observers on its own.
         *
         * This mode doesn't imply that the cell value doesn't (semantically) change,
         * it just means that this object doesn't need to be actively aware of that.
         * The value might be computed on demand.
         */
        InertModeT : ModeT,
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
        ActiveModeT : ModeT,
        >(
    initialMode: InertModeT,
) : CellImpl<ValueT>() {
    // TODO: Merge "stateless" and "stateful" observations
    // Rename to "observation" ?
    class StatelessObservationLink<ValueT>(
        private val observer: LinkedObserver<ValueT>,
        initialSource: StatelessCellImpl<ValueT, *, *, *>,
    ) : ObservationLink<ValueT> {
        private var _currentSource: StatelessCellImpl<ValueT, *, *, *> = initialSource

        override val currentSource: StatelessCellImpl<ValueT, *, *, *>
            get() = _currentSource

        fun relink(
            newSource: StatelessCellImpl<ValueT, *, *, *>,
        ) {
            _currentSource = newSource
        }

        override fun unobserve(): CellImpl<ValueT> {
            val currentSource = this.currentSource

            currentSource.observers.remove(observer)

            currentSource.enterIdleModeIfUnreferenced()

            return currentSource
        }
    }


    private var _currentMode: ModeT = initialMode

    protected val currentMode: ModeT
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

        enterActiveModeIfInert()

        return StatelessObservationLink(
            observer = observer,
            initialSource = this,
        )
    }

    private fun enterActiveModeIfInert() {
        val currentMode = asInertMode(this._currentMode) ?: return

        this._currentMode = enterActiveMode(
            previousMode = currentMode,
        )
    }

    private fun enterIdleModeIfUnreferenced() {
        val currentMode =
            asActiveMode(_currentMode) ?: throw IllegalStateException("The cell is not in the active mode")

        if (refCount == 0) {
            this._currentMode = enterInertMode(
                previousMode = currentMode,
            )
        }
    }

    override fun pin(): PinLink {
        ++pinCount

        enterActiveModeIfInert()

        return object : PinLink {
            private var wasUnpinned = false

            override fun unpin() {
                if (wasUnpinned) {
                    throw IllegalStateException("The pin has already been unpinned")
                }

                --pinCount

                enterIdleModeIfUnreferenced()

                wasUnpinned = true
            }
        }
    }

    override val newValues: EventStreamImpl<ValueT>
        get() = TODO()

    protected fun updateValue(
        newValue: ValueT,
    ) {
        // TODO: If the value is cached, update it

        observers.forEach {
            it.handleUpdate(
                newValue = newValue,
            )
        }
    }

    abstract fun asInertMode(
        mode: ModeT,
    ): InertModeT?

    abstract fun asActiveMode(
        mode: ModeT,
    ): ActiveModeT?

    abstract fun enterInertMode(
        previousMode: ActiveModeT,
    ): InertModeT

    abstract fun enterActiveMode(
        previousMode: InertModeT,
    ): ActiveModeT
}

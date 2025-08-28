package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction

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
) : StatelessCellBaseImpl<ValueT>() {
    private var _currentMode: ModeT = initialMode

    protected val currentMode: ModeT
        get() = _currentMode

    final override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        enterActiveMode(
            context = rewiringContext,
        )
    }

    final override fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        enterInertMode(
            context = rewiringContext,
        )
    }

    private fun enterActiveMode(
        context: Transaction.RewiringContext,
    ) {
        val currentMode: InertModeT = asInertMode(
            mode = this._currentMode,
        ) ?: throw IllegalStateException("The cell is not in the inert mode")

        this._currentMode = buildActiveMode(
            context = context,
            previousMode = currentMode,
        )
    }

    private fun enterInertMode(
        context: Transaction.RewiringContext,
    ) {
        val currentMode: ActiveModeT = asActiveMode(
            mode = _currentMode,
        ) ?: throw IllegalStateException("The cell is not in the active mode")

        this._currentMode = buildInertMode(
            context = context,
            previousMode = currentMode,
        )
    }

    abstract fun asInertMode(
        mode: ModeT,
    ): InertModeT?

    abstract fun asActiveMode(
        mode: ModeT,
    ): ActiveModeT?

    abstract fun buildInertMode(
        context: Transaction.RewiringContext,
        previousMode: ActiveModeT,
    ): InertModeT

    abstract fun buildActiveMode(
        context: Transaction.RewiringContext,
        previousMode: InertModeT,
    ): ActiveModeT
}

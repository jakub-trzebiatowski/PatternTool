package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction

internal class ManagedObservation<ValueT>(
    initialOrigin: CellImpl<ValueT>,
    val observer: Observer<ValueT>,
) : Observation<ValueT> {
    companion object {
        fun <ValueT> setup(
            context: Transaction.RewiringContext,
            initialOrigin: CellImpl<ValueT>,
            observer: Observer<ValueT>,
        ): ManagedObservation<ValueT> {
            val managedObservation = ManagedObservation(
                initialOrigin = initialOrigin,
                observer = observer,
            )

            initialOrigin.addObservation(
                context = context,
                observation = managedObservation,
            )

            return managedObservation
        }
    }

    private var _linkedOrigin: CellImpl<ValueT> = initialOrigin

    override fun relink(
        newOrigin: CellImpl<ValueT>,
    ) {
        _linkedOrigin = newOrigin
    }

    override val linkedOrigin: CellImpl<ValueT>
        get() = _linkedOrigin

    override fun observe(
        rewiringContext: Transaction.RewiringContext,
    ) {
        linkedOrigin.addObservation(
            context = rewiringContext,
            observation = this,
        )
    }

    override fun unobserve(
        rewiringContext: Transaction.RewiringContext,
    ): CellImpl<ValueT> {
        val finalOrigin = linkedOrigin

        finalOrigin.removeObservation(
            context = rewiringContext,
            observation = this,
        )

        return finalOrigin
    }
}

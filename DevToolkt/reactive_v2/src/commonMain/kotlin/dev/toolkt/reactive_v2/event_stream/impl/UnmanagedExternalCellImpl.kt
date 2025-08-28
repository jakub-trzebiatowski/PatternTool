package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.ExternalEventSource
import dev.toolkt.reactive_v2.ExternalObservableValue
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellImpl
import dev.toolkt.reactive_v2.cell.impl.ManagedCellImpl
import dev.toolkt.reactive_v2.cell.impl.Observation
import dev.toolkt.reactive_v2.cell.impl.Observer

internal class UnmanagedExternalCellImpl<ValueT> private constructor(
    externalSource: ExternalObservableValue<ValueT>,
) : CellImpl<ValueT>() {
    class ExternalObservation<ValueT>(
        override val linkedOrigin: UnmanagedExternalCellImpl<ValueT>,
        private val newValuesHandlerRegistrar: ExternalEventSource.ExternalRegistrar,
    ) : Observation<ValueT> {
        override fun relink(
            newOrigin: ManagedCellImpl<ValueT>,
        ) {
            TODO("Not yet implemented")
        }

        override fun observe(
            rewiringContext: Transaction.RewiringContext,
        ) {
            newValuesHandlerRegistrar.register()
        }

        override fun unobserve(
            rewiringContext: Transaction.RewiringContext,
        ): UnmanagedExternalCellImpl<ValueT> {
            newValuesHandlerRegistrar.unregister()

            return linkedOrigin
        }
    }

    companion object {
        fun <ValueT> bind(
            externalSource: ExternalObservableValue<ValueT>,
        ): UnmanagedExternalCellImpl<ValueT> = UnmanagedExternalCellImpl(
            externalSource = externalSource,
        )
    }

    private val oldValueVariable = externalSource.oldValueVariable

    private val newValuesSource = externalSource.newValuesSource

    override fun sampleOldValue(): ValueT = oldValueVariable.read()

    override fun observe(
        context: Transaction.RewiringContext,
        observer: Observer<ValueT>,
    ): Observation<ValueT> {
        val newValuesHandlerRegistrar = newValuesSource.bind(
            handler = object : ExternalEventSource.EventHandler<ValueT> {
                override fun handleExternalEvent(
                    event: ValueT,
                ) {
                    // Thought: We spawn a separate transaction for each observer,
                    // while the external observable value updates its internal value
                    // only after it notifies all listeners, leading to a situation
                    // where potentially a followup transaction can't perceive a new, updated
                    // value when it should.
                    // A potential conclusion is that unmanaged external cells (or any
                    // unmanaged cells, for what it matters) might not work conceptually.
                    // When the followup transactions are considered, it's questionable
                    // if external observable values can be modelled correctly at all.
                    // We might need to always wrap them and manage the internal
                    // values on our own. That's always necessary for external observable
                    // values which pre-update their internal value, which is the majority
                    // of external observable values anyway.
                    //
                    // In pure theory, unmanaged external cells could work if
                    // a) the external observable post-updates its value
                    // b) we utilized the top-level JavaScript queue for scheduling followup transactions
                    //
                    // Another purely theoretical solution would be to store a new value temporarily
                    // within the reactive system, but drop it after the transaction group finishes, as we know
                    // [assume] that the external system updates the value on its side.
                    //
                    // These solutions are quite invasive, and it's unclear if they provide any practical benefit
                    // besides saving a few bytes of operating memory (if any, as the references are likely to be
                    // shared). _Maybe_ this whole topic would be justified if we analyzed external observable
                    // collections.
                    //
                    // The most straight-forward solution is to go with managed external cells. Their downside
                    // is that we need to maintain the value statefully, which requires lifetime management.
                    // With a finalization-powered hold, it shouldn't be a big issue. It's still a pity that
                    // there's no clear obvious way of integrating with external observables without depending
                    // on finalization or manual lifetime management.
                    Transaction.propagate { propagationContext ->
                        observer.handleUpdate(
                            propagationContext = propagationContext,
                            newValue = event,
                        )
                    }
                }
            },
        ).apply {
            register()
        }

        return ExternalObservation(
            linkedOrigin = this,
            newValuesHandlerRegistrar = newValuesHandlerRegistrar,
        )
    }

    override fun pin(
        rewiringContext: Transaction.RewiringContext,
    ): Nothing? = null

    override val updatedValues: EventStreamImpl<ValueT>
        get() = ExternalEventStreamImpl.bind(
            externalSource = newValuesSource,
        )
}

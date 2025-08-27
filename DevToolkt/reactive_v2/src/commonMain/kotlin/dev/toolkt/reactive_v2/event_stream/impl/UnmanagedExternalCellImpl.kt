package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.ExternalEventSource
import dev.toolkt.reactive_v2.ExternalObservableValue
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.impl.CellBaseImpl
import dev.toolkt.reactive_v2.cell.impl.Observation
import dev.toolkt.reactive_v2.cell.impl.Observer

internal class UnmanagedExternalCellImpl<ValueT> private constructor(
    externalSource: ExternalObservableValue<ValueT>,
) : CellBaseImpl<ValueT>() {
    class ExternalObservation<ValueT>(
        override val linkedOrigin: UnmanagedExternalCellImpl<ValueT>,
        private val newValuesHandlerRegistrar: ExternalEventSource.ExternalRegistrar,
    ) : Observation<ValueT> {
        override fun unobserve(
            context: Transaction.RewiringContext,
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
        context: Transaction.RewiringContext,
    ): Nothing? = null

    override val updatedValues: EventStreamImpl<ValueT>
        get() = ExternalEventStreamImpl.bind(
            externalSource = newValuesSource,
        )
}

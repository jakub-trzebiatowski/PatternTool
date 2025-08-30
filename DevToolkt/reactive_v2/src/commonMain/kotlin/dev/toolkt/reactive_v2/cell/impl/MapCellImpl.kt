package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.MapEventStreamImplAlt

internal class MapCellImpl<ValueT, TransformedValueT>(
    source: CellImpl<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : StatelessCellBaseImpl<TransformedValueT>() {
    private val sourceObservation = source.bindObserver(
        observer = object : Observer<ValueT>() {
            override fun handleUpdate(
                propagationContext: Transaction.PropagationContext,
                newValue: ValueT,
                isFreezing: Boolean,
            ) {
                updateValue(
                    propagationContext = propagationContext,
                    newValue = transform(newValue),
                    isFreezing = isFreezing,
                )
            }
        },
    )

    override val newValues: EventStreamImpl<TransformedValueT>
        get() = MapEventStreamImplAlt(
            sourceEventStream = sourceObservation.linkedOrigin.newValues,
            transform = transform,
        )

    override fun computeValue(): TransformedValueT = transform(
        sourceObservation.linkedOrigin.sampleOldValue(),
    )

    override fun activate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        sourceObservation.observe(
            rewiringContext = rewiringContext,
        )
    }

    override fun deactivate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        sourceObservation.unobserve(
            rewiringContext = rewiringContext,
        )
    }
}

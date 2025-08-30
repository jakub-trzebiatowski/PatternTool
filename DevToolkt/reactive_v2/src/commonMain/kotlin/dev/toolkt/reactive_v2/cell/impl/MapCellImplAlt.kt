package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v2.event_stream.impl.MapEventStreamImplAlt
import dev.toolkt.reactive_v2.event_stream.impl.StatelessCellImplAlt
import kotlin.jvm.JvmInline

internal class MapCellImplAlt<ValueT, TransformedValueT>(
    sourceCell: CellImpl<ValueT>,
    private val transform: (ValueT) -> TransformedValueT,
) : StatelessCellImplAlt<
        TransformedValueT,
        MapCellImplAlt.DependencyBundle<ValueT>,
        >(
    initialDependencyBundle = DependencyBundle(
        sourceCell = sourceCell,
    ),
) {
    @JvmInline
    value class DependencyBundle<ValueT>(
        val sourceCell: CellImpl<ValueT>,
    )

    override fun computeValuePassively(
        dependencyBundle: DependencyBundle<ValueT>,
    ): TransformedValueT = transform(
        dependencyBundle.sourceCell.resolve().sampleOldValue(),
    )

    override fun startUpdating(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<ValueT>,
    ): UpdateProcess<DependencyBundle<ValueT>, TransformedValueT> =
        object : UpdateProcess<DependencyBundle<ValueT>, TransformedValueT> {
            private val sourceCellObservation = dependencyBundle.sourceCell.observe(
                rewiringContext = rewiringContext,
                observer = object : Observer<ValueT>() {
                    override fun handleUpdate(
                        propagationContext: Transaction.PropagationContext,
                        valueUpdate: ValueUpdate<ValueT>?,
                        isFreezing: Boolean,
                    ) {
                        updateValue(
                            propagationContext = propagationContext,
                            valueUpdate = valueUpdate?.map(transform),
                            isFreezing = isFreezing,
                        )
                    }
                },
            )

            override fun getFreshDependencyBundle(): DependencyBundle<ValueT> = DependencyBundle(
                sourceCell = sourceCellObservation.linkedOrigin,
            )

            override fun stopUpdating(
                rewiringContext: Transaction.RewiringContext,
            ): DependencyBundle<ValueT> {
                val sourceCell = sourceCellObservation.unobserve(
                    rewiringContext = rewiringContext,
                )

                return DependencyBundle(
                    sourceCell = sourceCell,
                )
            }

            override fun computeValueActively(): TransformedValueT = transform(
                sourceCellObservation.linkedOrigin.sampleOldValue(),
            )
        }

    override val newValues: EventStreamImpl<TransformedValueT>
        get() = MapEventStreamImplAlt(
            sourceEventStream = getFreshDependencyBundle().sourceCell.resolve().newValues,
            transform = transform,
        )
}

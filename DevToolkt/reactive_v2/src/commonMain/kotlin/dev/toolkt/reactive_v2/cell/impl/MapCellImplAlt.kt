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
        dependencyBundle.sourceCell.sampleOldValue(),
    )

    override fun getNewValuesPassively(
        dependencyBundle: DependencyBundle<ValueT>,
    ): EventStreamImpl<TransformedValueT> = getNewValues(
        sourceCell = dependencyBundle.sourceCell,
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
                        newValue: ValueT,
                    ) {
                        updateValue(
                            propagationContext = propagationContext,
                            newValue = transform(newValue),
                        )
                    }
                },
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

            override fun getNewValuesActively(): EventStreamImpl<TransformedValueT> = getNewValues(
                sourceCell = sourceCellObservation.linkedOrigin,
            )
        }

    private fun getNewValues(
        sourceCell: CellImpl<ValueT>,
    ): EventStreamImpl<TransformedValueT> = MapEventStreamImplAlt(
        sourceEventStream = sourceCell.newValues,
        transform = transform,
    )
}

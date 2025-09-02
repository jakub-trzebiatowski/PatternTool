package dev.toolkt.reactive_v3.cell.impl

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.Cell
import dev.toolkt.reactive_v3.event_stream.impl.EventStreamImpl
import dev.toolkt.reactive_v3.event_stream.impl.StatelessCellImplAlt

internal class Map2CellImpl<ValueT1, ValueT2, TransformedValueT>(
    sourceCell1: CellImpl<ValueT1>,
    sourceCell2: CellImpl<ValueT2>,
    private val transform: (ValueT1, ValueT2) -> TransformedValueT,
) : StatelessCellImplAlt<
        TransformedValueT,
        Map2CellImpl.DependencyBundle<ValueT1, ValueT2>,
        >(
    initialDependencyBundle = DependencyBundle(
        sourceCell1 = sourceCell1,
        sourceCell2 = sourceCell2,
    ),
) {
    data class DependencyBundle<ValueT1, ValueT2>(
        val sourceCell1: CellImpl<ValueT1>,
        val sourceCell2: CellImpl<ValueT2>,
    )

    override fun computeValuePassively(
        dependencyBundle: DependencyBundle<ValueT1, ValueT2>,
    ): TransformedValueT = transform(
        dependencyBundle.sourceCell1.resolve().sampleOldValue(),
        dependencyBundle.sourceCell2.resolve().sampleOldValue(),
    )

    override fun startUpdating(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<ValueT1, ValueT2>,
    ): UpdateProcess<DependencyBundle<ValueT1, ValueT2>, TransformedValueT> =
        object : UpdateProcess<DependencyBundle<ValueT1, ValueT2>, TransformedValueT> {
            private val sourceCellObservation1 = dependencyBundle.sourceCell1.observe(
                rewiringContext = rewiringContext,
                observer = object : Observer<ValueT1>() {
                    override fun handleUpdate(
                        propagationContext: Transaction.PropagationContext,
                        valueUpdate: ValueUpdate<ValueT1>?,
                        isFreezing: Boolean,
                    ) {
                        TODO()
                    }
                },
            )

            private val sourceCellObservation2 = dependencyBundle.sourceCell2.observe(
                rewiringContext = rewiringContext,
                observer = object : Observer<ValueT2>() {
                    override fun handleUpdate(
                        propagationContext: Transaction.PropagationContext,
                        valueUpdate: ValueUpdate<ValueT2>?,
                        isFreezing: Boolean,
                    ) {
                        TODO()
                    }
                },
            )

            override fun getFreshDependencyBundle(): DependencyBundle<ValueT1, ValueT2> = DependencyBundle(
                sourceCell1 = sourceCellObservation1.linkedOrigin,
                sourceCell2 = sourceCellObservation2.linkedOrigin,
            )

            override fun stopUpdating(
                rewiringContext: Transaction.RewiringContext,
            ): DependencyBundle<ValueT1, ValueT2> {
                val sourceCell1 = sourceCellObservation1.unobserve(
                    rewiringContext = rewiringContext,
                )

                val sourceCell2 = sourceCellObservation2.unobserve(
                    rewiringContext = rewiringContext,
                )

                return DependencyBundle(
                    sourceCell1 = sourceCell1,
                    sourceCell2 = sourceCell2,
                )
            }

            override fun computeValueActively(): TransformedValueT = transform(
                sourceCellObservation1.linkedOrigin.sampleOldValue(),
                sourceCellObservation2.linkedOrigin.sampleOldValue(),
            )
        }

    override val newValues: EventStreamImpl<TransformedValueT>
        get() = TODO()
}

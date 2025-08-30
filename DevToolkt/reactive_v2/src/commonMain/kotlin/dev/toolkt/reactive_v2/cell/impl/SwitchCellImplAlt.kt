package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.Cell
import dev.toolkt.reactive_v2.event_stream.impl.StatelessCellImplAlt
import kotlin.jvm.JvmInline

internal class SwitchCellImplAlt<ValueT>(
    outerCell: CellImpl<Cell<ValueT>>,
) : StatelessCellImplAlt<
        ValueT,
        SwitchCellImplAlt.DependencyBundle<ValueT>,
        >(
    initialDependencyBundle = DependencyBundle(
        outerCell = outerCell,
    ),
) {
    @JvmInline
    value class DependencyBundle<ValueT>(
        val outerCell: CellImpl<Cell<ValueT>>,
    )

    override fun computeValuePassively(
        dependencyBundle: DependencyBundle<ValueT>,
    ): ValueT = getInnerCellPassively(
        dependencyBundle = dependencyBundle,
    ).sampleOldValue()

    override fun startUpdating(
        rewiringContext: Transaction.RewiringContext,
        dependencyBundle: DependencyBundle<ValueT>,
    ): UpdateProcess<DependencyBundle<ValueT>, ValueT> = object : UpdateProcess<DependencyBundle<ValueT>, ValueT> {
        private val outerCellObservation = dependencyBundle.outerCell.resolve().observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<Cell<ValueT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: Cell<ValueT>,
                    isFreezing: Boolean,
                ) {
                    val newInnerCell = newValue.impl.resolve()

                    updateValue(
                        propagationContext = propagationContext,
                        newValue = newInnerCell.sampleOldValue(),
                        isFreezing = isFreezing && newInnerCell.isFrozen,
                    )

                    propagationContext.enqueueRewiring { rewiringContext ->
                        innerCellObservation.unobserve(
                            rewiringContext = rewiringContext,
                        )

                        if (isFreezing) {
                            if (newInnerCell.isFrozen) {
                                freeze(
                                    rewiringContext = rewiringContext,
                                )
                            } else {
                                switchTo(
                                    rewiringContext = rewiringContext,
                                    successorCell = newInnerCell,
                                )
                            }
                        } else {
                            innerCellObservation = subscribeToInnerCell(
                                rewiringContext = rewiringContext,
                                innerCell = newInnerCell,
                            )
                        }
                    }
                }
            },
        )

        private var innerCellObservation: Observation<ValueT> = subscribeToInnerCell(
            rewiringContext = rewiringContext,
            innerCell = getInnerCellPassively(
                dependencyBundle = dependencyBundle,
            ),
        )

        override fun getFreshDependencyBundle(): DependencyBundle<ValueT> = DependencyBundle(
            outerCell = getOuterCellActively(),
        )

        override fun stopUpdating(
            rewiringContext: Transaction.RewiringContext,
        ): DependencyBundle<ValueT> {
            val outerCell = outerCellObservation.unobserve(
                rewiringContext = rewiringContext,
            )

            return DependencyBundle(
                outerCell = outerCell,
            )
        }

        override fun computeValueActively(): ValueT = getInnerCellActively().sampleOldValue()

        private fun getOuterCellActively(): CellImpl<Cell<ValueT>> = outerCellObservation.linkedOrigin

        private fun getInnerCellActively(): CellImpl<ValueT> = innerCellObservation.linkedOrigin

        private fun subscribeToInnerCell(
            rewiringContext: Transaction.RewiringContext,
            innerCell: CellImpl<ValueT>,
        ): Observation<ValueT> = innerCell.observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<ValueT>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    newValue: ValueT,
                    isFreezing: Boolean,
                ) {
                    updateValue(
                        propagationContext = propagationContext,
                        newValue = newValue,
                        isFreezing = isFreezing,
                    )

                    val outerCell = getOuterCellActively()

                    if (isFreezing && outerCell.isFrozen) {
                        propagationContext.enqueueRewiring { rewiringContext ->
                            freeze(
                                rewiringContext = rewiringContext,
                            )
                        }
                    }
                }
            },
        )
    }

    private fun getInnerCellPassively(
        dependencyBundle: DependencyBundle<ValueT>,
    ): CellImpl<ValueT> = dependencyBundle.outerCell.resolve().sampleOldValue().impl
}

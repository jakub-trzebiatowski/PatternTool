package dev.toolkt.reactive_v2.cell.impl

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.ProperCell
import dev.toolkt.reactive_v2.cell.impl
import dev.toolkt.reactive_v2.event_stream.impl.StatelessCellImplAlt
import kotlin.jvm.JvmInline

internal class SwitchCellImplAlt<ValueT>(
    outerCell: CellImpl<ProperCell<ValueT>>,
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
        val outerCell: CellImpl<ProperCell<ValueT>>,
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
            observer = object : Observer<ProperCell<ValueT>>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    valueUpdate: ValueUpdate<ProperCell<ValueT>>?,
                    isFreezing: Boolean,
                ) {
                    val newInnerCell = valueUpdate?.newValue?.impl?.resolve()

                    val effectiveNewInnerCell = newInnerCell ?: getInnerCellActively()

                    val shouldFreeze = isFreezing && effectiveNewInnerCell.isFrozen

                    updateValue(
                        propagationContext = propagationContext,
                        valueUpdate = newInnerCell?.let {
                            ValueUpdate(
                                newValue = it.sampleOldValue(),
                            )
                        },
                        isFreezing = shouldFreeze,
                    )

                    propagationContext.enqueueRewiring { rewiringContext ->
                        innerCellObservation.unobserve(
                            rewiringContext = rewiringContext,
                        )

                        if (isFreezing) {
                            if (effectiveNewInnerCell.isFrozen) {
                                freeze(
                                    rewiringContext = rewiringContext,
                                )
                            } else {
                                switchTo(
                                    rewiringContext = rewiringContext,
                                    successorCell = effectiveNewInnerCell,
                                )
                            }
                        } else {
                            innerCellObservation = subscribeToInnerCell(
                                rewiringContext = rewiringContext,
                                innerCell = newInnerCell!!, // It should be non-null at this point!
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

        private fun getOuterCellActively(): CellImpl<ProperCell<ValueT>> = outerCellObservation.linkedOrigin

        private fun getInnerCellActively(): CellImpl<ValueT> = innerCellObservation.linkedOrigin

        private fun subscribeToInnerCell(
            rewiringContext: Transaction.RewiringContext,
            innerCell: CellImpl<ValueT>,
        ): Observation<ValueT> = innerCell.observe(
            rewiringContext = rewiringContext,
            observer = object : Observer<ValueT>() {
                override fun handleUpdate(
                    propagationContext: Transaction.PropagationContext,
                    valueUpdate: ValueUpdate<ValueT>?,
                    isFreezing: Boolean,
                ) {
                    val outerCell = getOuterCellActively()

                    val shouldFreeze = isFreezing && outerCell.isFrozen

                    updateValue(
                        propagationContext = propagationContext,
                        valueUpdate = valueUpdate,
                        isFreezing = shouldFreeze,
                    )

                    if (shouldFreeze) {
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

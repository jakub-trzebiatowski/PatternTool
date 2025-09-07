package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Entity
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import kotlin.jvm.JvmInline

internal sealed class CellVertex<out ValueT> : Entity() {
    sealed class Update<out ValueT> {
        abstract fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>?
    }

    data object NullUpdate : Update<Nothing>() {
        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): Nothing? = null
    }

    sealed class EffectiveUpdate<out ValueT> : Update<ValueT>()

    data class PlainUpdate<out ValueT>(
        val updatedValue: UpdatedValue<ValueT>,
    ) : EffectiveUpdate<ValueT>() {
        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>? = updatedValue
    }

    sealed class SuccessionUpdate<out ValueT> : EffectiveUpdate<ValueT>() {
        abstract val replacementCellVertex: CellVertex<ValueT>


        abstract fun toFinalSwitchUpdate(): FinalSwitchUpdate<ValueT>
    }

    data class FinalSwitchUpdate<out ValueT>(
        val finalCellVertex: CellVertex<ValueT>,
    ) : SuccessionUpdate<ValueT>() {
        fun toPlainUpdate(
            propagationContext: Transaction.PropagationContext,
        ): PlainUpdate<ValueT> = PlainUpdate(
            updatedValue = retrieveUpdatedValue(
                propagationContext = propagationContext,
            )
        )

        override val replacementCellVertex: CellVertex<ValueT>
            get() = finalCellVertex

        override fun toFinalSwitchUpdate(): FinalSwitchUpdate<ValueT> = this

        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT> = UpdatedValue(
            value = replacementCellVertex.retrieveNewValue(
                propagationContext = propagationContext,
            ),
        )
    }

    data class CompressionUpdate<out ValueT>(
        val targetCellVertex: CellVertex<ValueT>,
    ) : SuccessionUpdate<ValueT>() {
        override val replacementCellVertex: CellVertex<ValueT>
            get() = targetCellVertex

        override fun toFinalSwitchUpdate(): FinalSwitchUpdate<ValueT> = FinalSwitchUpdate(
            finalCellVertex = targetCellVertex,
        )

        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): Nothing? = null
    }

    /**
     * A boxed updated value that allows supporting nullable [ValueT].
     */
    @JvmInline
    value class UpdatedValue<out ValueT>(
        val value: ValueT,
    )

    data class NewValue<out ValueT>(
        val value: ValueT,
        val isUpdated: Boolean,
    )

    internal abstract fun ensureFresh(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<ValueT>

    internal abstract fun retrieveStableValue(
        probingContext: Transaction.ProbingContext,
    ): ValueT

    internal abstract fun retrieveUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<ValueT>?

    internal abstract fun retrieveUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<ValueT>

//    internal fun retrieveNewValue(
//        propagationContext: Transaction.PropagationContext,
//    ): NewValue<ValueT> {
//        val updatedValue = retrieveUpdatedValue(
//            propagationContext = propagationContext,
//        )
//
//        return when (updatedValue) {
//            null -> NewValue(
//                value = retrieveStableValue(
//                    probingContext = propagationContext,
//                ),
//                isUpdated = false,
//            )
//
//            else -> NewValue(
//                value = updatedValue.value,
//                isUpdated = true,
//            )
//        }
//    }

    // if fresh??
    internal abstract fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): CellVertex<TransformedValueT>

    internal abstract fun wrap(): Cell<ValueT>
}

internal fun <ValueT> CellVertex<ValueT>.retrieveNewValue(
    propagationContext: Transaction.PropagationContext,
): ValueT = retrieveUpdate(
    propagationContext = propagationContext,
).retrieveNewValue(
    propagationContext = propagationContext,
    cellVertex = this,
)

internal fun <ValueT> CellVertex.Update<ValueT>.retrieveNewValue(
    propagationContext: Transaction.PropagationContext,
    cellVertex: CellVertex<ValueT>,
): ValueT {
    val updatedValue = retrieveUpdatedValue(
        propagationContext = propagationContext,
    )

    return when (updatedValue) {
        null -> cellVertex.retrieveStableValue(
            probingContext = propagationContext,
        )

        else -> updatedValue.value
    }
}

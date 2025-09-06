package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Entity
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import kotlin.jvm.JvmInline

sealed class CellVertex<out ValueT> : Entity() {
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

    internal fun retrieveEffectiveNewValue(
        propagationContext: Transaction.PropagationContext,
    ): ValueT = retrieveNewValue(
        propagationContext = propagationContext,
    ).value

    internal fun retrieveNewValue(
        propagationContext: Transaction.PropagationContext,
    ): NewValue<ValueT> {
        val updatedValue = retrieveUpdatedValue(
            propagationContext = propagationContext,
        )

        return when (updatedValue) {
            null -> NewValue(
                value = retrieveStableValue(
                    probingContext = propagationContext,
                ),
                isUpdated = false,
            )

            else -> NewValue(
                value = updatedValue.value,
                isUpdated = true,
            )
        }
    }

    // if fresh??
    internal abstract fun <TransformedValueT> map(
        transform: (ValueT) -> TransformedValueT,
    ): CellVertex<TransformedValueT>

    internal abstract fun wrap(): Cell<ValueT>
}

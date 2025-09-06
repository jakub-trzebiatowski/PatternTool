package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Entity
import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.Cell
import kotlin.jvm.JvmInline

internal sealed class CellVertex<out ValueT> : Entity() {
    sealed interface Update<out ValueT> {
        fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>?
    }

    data object NullUpdate : Update<Nothing> {
        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): Nothing? = null
    }

    @JvmInline
    value class PlainUpdate<out ValueT>(
        val updatedValue: UpdatedValue<ValueT>,
    ) : Update<ValueT> {
        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>? = updatedValue
    }

    @JvmInline
    value class SwitchUpdate<out ValueT>(
        val finalCellVertex: CellVertex<ValueT>,
    ) : Update<ValueT> {
        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>? = finalCellVertex.retrieveUpdatedValue(
            propagationContext,
        )
    }

    @JvmInline
    value class FreezeUpdate<out ValueT>(
        val frozenCellVertex: InertCellVertex<ValueT>,
    ) : Update<ValueT> {
        override fun retrieveUpdatedValue(
            propagationContext: Transaction.PropagationContext,
        ): UpdatedValue<ValueT>? = frozenCellVertex.retrieveUpdatedValue(
            propagationContext,
        )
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
    ): Update<ValueT>?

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

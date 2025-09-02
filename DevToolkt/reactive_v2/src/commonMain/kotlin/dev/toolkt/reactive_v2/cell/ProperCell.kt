package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.cell.impl.CellImpl
import kotlin.jvm.JvmInline

sealed interface ProperCell<ValueT> : Cell<ValueT>

internal val <ValueT> ProperCell<ValueT>.impl: CellImpl<ValueT>
    get() = when (this) {
        is IntermediateCell<ValueT> -> impl
    }

@JvmInline
value class IntermediateCell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
) : ProperCell<ValueT>

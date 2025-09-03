package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.cell.impl.CellImpl
import kotlin.jvm.JvmInline

sealed interface LiveCell<ValueT> : Cell<ValueT>

internal val <ValueT> LiveCell<ValueT>.impl: CellImpl<ValueT>
    get() = when (this) {
        is OperatedCell<ValueT> -> impl
    }

@JvmInline
value class OperatedCell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
) : LiveCell<ValueT>

package dev.toolkt.reactive_v2.cell

import kotlin.jvm.JvmInline

@JvmInline
value class Cell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
)

package dev.toolkt.reactive_v2.cell

import kotlin.jvm.JvmInline

@JvmInline
value class ConstCell<ValueT> internal constructor(
    val constValue: ValueT,
) : Cell<ValueT>

package dev.toolkt.reactive_v2.cell

import kotlin.jvm.JvmInline

@JvmInline
value class ValueCell<ValueT> internal constructor(
    override val constValue: ValueT,
) : ConstCell<ValueT>

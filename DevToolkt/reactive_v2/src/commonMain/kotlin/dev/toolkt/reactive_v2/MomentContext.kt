package dev.toolkt.reactive_v2

import kotlin.jvm.JvmInline

@JvmInline
value class MomentContext(
    internal val transaction: Transaction,
)

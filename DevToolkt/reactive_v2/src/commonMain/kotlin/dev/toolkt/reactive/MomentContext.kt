package dev.toolkt.reactive

import kotlin.jvm.JvmInline

@JvmInline
value class MomentContext(
    internal val transaction: Transaction,
)

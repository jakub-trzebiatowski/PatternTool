package dev.toolkt.reactive_v3

import kotlin.jvm.JvmInline

@JvmInline
value class MomentContext internal constructor(
    internal val propagationContext: Transaction.PropagationContext,
)

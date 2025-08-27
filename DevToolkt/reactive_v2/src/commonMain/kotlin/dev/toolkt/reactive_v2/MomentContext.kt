package dev.toolkt.reactive_v2

import kotlin.jvm.JvmInline

@JvmInline
value class MomentContext internal constructor(
    internal val propagationContext: Transaction.PropagationContext,
)

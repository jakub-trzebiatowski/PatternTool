package dev.toolkt.reactive_v4

import kotlin.jvm.JvmInline

@JvmInline
value class MomentContext internal constructor(
    internal val propagationContext: Transaction.PropagationContext,
) {
    internal val probingContext: Transaction.ProbingContext
        get() = propagationContext
}

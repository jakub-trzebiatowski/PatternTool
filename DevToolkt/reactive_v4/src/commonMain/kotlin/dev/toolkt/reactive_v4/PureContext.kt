package dev.toolkt.reactive_v4

import kotlin.jvm.JvmInline

@JvmInline
value class PureContext internal constructor(
    internal val probingContext: Transaction.ProbingContext,
)

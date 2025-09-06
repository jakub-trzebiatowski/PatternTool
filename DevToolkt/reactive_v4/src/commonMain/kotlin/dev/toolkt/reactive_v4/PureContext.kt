package dev.toolkt.reactive_v4

abstract class PureContext internal constructor() {
    object External : PureContext() {
        override val probingContext: Transaction.ProbingContext = object : Transaction.ProbingContext {
            override fun enqueueReset(
                block: (Transaction.ResettingContext) -> Unit,
            ) {
                TODO("Not yet implemented")
            }
        }
    }

    internal abstract val probingContext: Transaction.ProbingContext
}

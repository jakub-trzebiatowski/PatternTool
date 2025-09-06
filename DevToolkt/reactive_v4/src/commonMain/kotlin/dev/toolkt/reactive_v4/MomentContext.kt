package dev.toolkt.reactive_v4

abstract class MomentContext : PureContext() {
    internal abstract val propagationContext: Transaction.PropagationContext
}

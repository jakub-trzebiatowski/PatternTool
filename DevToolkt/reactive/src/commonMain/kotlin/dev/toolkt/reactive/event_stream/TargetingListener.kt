package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.Listener
import dev.toolkt.reactive.effect.Transaction

typealias TargetingListenerFn<TargetT, EventT> = (TargetT, EventT) -> Unit

interface TargetingListener<in TargetT : Any, in EventT> {
    object Noop : TargetingListener<Any, Any?> {
        override fun handle(
            transaction: Transaction,
            target: Any,
            event: Any?,
        ): Listener.Conclusion = Listener.Conclusion.KeepListening
    }

    companion object {
        fun <TargetT : Any, EventT> wrap(
            fn: TargetingListenerFn<TargetT, EventT>,
        ): TargetingListener<TargetT, EventT> = object : TargetingListener<TargetT, EventT> {
            override fun handle(
                transaction: Transaction,
                target: TargetT,
                event: EventT,
            ): Listener.Conclusion {
                fn(target, event)

                return Listener.Conclusion.KeepListening
            }
        }
    }

    /**
     * A function that accepts a target and an event.
     */
    fun handle(
        transaction: Transaction,
        target: TargetT,
        event: EventT,
    ): Listener.Conclusion
}

abstract class UnconditionalTargetingListener<in TargetT : Any, in EventT> : TargetingListener<TargetT, EventT> {
    final override fun handle(
        transaction: Transaction,
        target: TargetT,
        event: EventT,
    ): Listener.Conclusion {
        handleUnconditionally(
            transaction = transaction,
            target = target,
            event = event,
        )

        return Listener.Conclusion.KeepListening
    }

    /**
     * A function that accepts a target and an event.
     */
    abstract fun handleUnconditionally(
        transaction: Transaction,
        target: TargetT,
        event: EventT,
    )
}

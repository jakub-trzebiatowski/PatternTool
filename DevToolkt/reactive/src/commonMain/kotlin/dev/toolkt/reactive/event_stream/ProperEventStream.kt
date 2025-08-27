package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.ListenerFn
import dev.toolkt.reactive.Subscription
import dev.toolkt.reactive.UnconditionalListener
import dev.toolkt.reactive.future.Future
import dev.toolkt.reactive.future.Future.Pending
import dev.toolkt.reactive.future.PlainFuture
import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.Transaction

abstract class ProperEventStream<EventT> : EventStream<EventT> {
    companion object {
        private var nextId = 0
    }

    internal var id = nextId++

    final override fun <Er> map(
        transform: (EventT) -> Er,
    ): EventStream<Er> = MapEventStream(
        source = this,
        transform = { event ->
            transform(event)
        },
    )

    final override fun filter(
        predicate: (EventT) -> Boolean,
    ): EventStream<EventT> = FilterEventStream(
        source = this,
        predicate = { event ->
            predicate(event)
        },
    )

    override fun <Er : Any> mapNotNull(
        transform: (EventT) -> Er?,
    ): EventStream<Er> = MapNotNullEventStream(
        source = this,
        transform = { event ->
            transform(event)
        },
    )

    context(momentContext: MomentContext) final override fun take(
        count: Int,
    ): EventStream<EventT> {
        require(count >= 0)

        return when (count) {
            0 -> NeverEventStream

            else -> TakeEventStream.construct(
                source = this,
                count = count,
            )
        }
    }

    context(momentContext: MomentContext) final override fun next(): Future<EventT> = PlainFuture(
        state = single().map {
            Future.Fulfilled(it)
        }.hold(Pending),
    )

    final override fun <T : Any> pipe(
        target: T,
        forward: (T, EventT) -> Unit,
    ): Subscription = listenWeak(
        target = target,
        listener = forward,
    )

    override fun forEachUnmanaged(
        effect: (EventT) -> Unit,
    ) {
        listen(
            listener = object : UnconditionalListener<EventT>() {
                override fun handleUnconditionally(
                    transaction: Transaction,
                    event: EventT,
                ) {
                    effect(event)
                }
            },
        )
    }

    protected fun <EventT2> EventStream<EventT2>.listen(
        listener: ListenerFn<EventT2>,
    ): Subscription = listenInDependent(
        dependentId = id,
        listener = listener,
    )
}

package dev.toolkt.reactive.event_stream

import dev.toolkt.core.lazy.LazyUtils
import dev.toolkt.reactive.Listener
import dev.toolkt.reactive.Subscription
import dev.toolkt.reactive.cell.Cell
import dev.toolkt.reactive.cell.HoldCell
import dev.toolkt.reactive.cell.HoldCellNg
import dev.toolkt.reactive.effect.ActionContext
import dev.toolkt.reactive.effect.Effect
import dev.toolkt.reactive.effect.Effective
import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.effect.Transaction
import dev.toolkt.reactive.effect.Trigger
import dev.toolkt.reactive.effect.TriggerBase
import dev.toolkt.reactive.future.Future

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

interface EventStream<out EventT> {
    companion object {
        val Never: EventStream<Nothing> = NeverEventStream

        context(momentContext: MomentContext) fun <EventT> spark(
            event: EventT,
        ): EventStream<EventT> = SparkEventStream.cause(
            event = event,
        )

        fun <E, R> looped(
            block: (EventStream<E>) -> Pair<R, EventStream<E>>,
        ): R = LazyUtils.looped { loopedEventStreamLazy ->
            block(
                LazyEventStream(
                    eventStreamLazy = loopedEventStreamLazy,
                ),
            )
        }

        fun <EventT> lazy(
            eventStreamLazy: Lazy<EventStream<EventT>>,
        ): EventStream<EventT> = LazyEventStream(
            eventStreamLazy = eventStreamLazy,
        )

        fun <EventT, ResultT> loopedInEffect(
            block: (EventStream<EventT>) -> Effect<Pair<ResultT, EventStream<EventT>>>,
        ): Effect<ResultT> = Effect.looped { loopedEventStreamLazy: Lazy<EventStream<EventT>> ->
            block(
                lazy(eventStreamLazy = loopedEventStreamLazy),
            )
        }

        fun <V> divert(
            nestedEventStream: Cell<EventStream<V>>,
        ): EventStream<V> = DivertEventStream(
            source = nestedEventStream,
        )

        fun <E> merge(
            source1: EventStream<E>,
            source2: EventStream<E>,
        ): EventStream<E> = when {
            source1 == NeverEventStream -> source2
            source2 == NeverEventStream -> source1
            else -> MergeEventStream(
                source1 = source1,
                source2 = source2,
            )
        }

        fun <E> mergeAll(
            vararg sources: EventStream<E>,
        ): EventStream<E> = mergeAll(
            sources = sources.toList(),
        )

        fun <E> mergeAll(
            sources: List<EventStream<E>>,
        ): EventStream<E> = StaticMergeAllEventStream(
            sources = sources,
        )

        /**
         * Observes an external event source.
         *
         * @param observeExternally - A function that, given a stream controller, returns an [ExternalObserver] connecting
         * an external source to the stream. Executed in the propagation phase. Should not directly mutate the external
         * system in an observable way.
         *
         * @return An [EventStream] driven by the external source.
         */
        fun <EventT> observeExternal(
            observeExternally: (Controller<EventT>) -> ExternalObserver,
        ): EventStream<EventT> = PassiveExternalEventStream(
            observeExternally = observeExternally,
        )

        /**
         * Activates an external event source.
         *
         * @param startExternally - A function that starts the external source and returns an [ExternalSubscription]
         * that can be used to stop the external source. Executed in the mutation phase.
         *
         * @return An [Effect] that, once started, activates the external source
         * and gives an [EventStream] driven by an external source. Once the effect
         * is ended, the external source is stopped.
         */
        context(actionContext: ActionContext) fun <EventT> startExternal(
            startExternally: (Controller<EventT>) -> ExternalSubscription,
        ): Effect<EventStream<EventT>> = object : Effect<EventStream<EventT>> {
            context(actionContext: ActionContext) override fun start(): Effective<EventStream<EventT>> =
                ActiveExternalEventStream.start(
                    startExternally = startExternally,
                )
        }
    }

    interface Controller<EventT> {
        fun accept(
            event: EventT,
        )
    }

    interface ExternalObserver {
        /**
         * Register the external observer. The observer registration shouldn't cause
         * the external system to change its behavior in an observable way.
         *
         * This method is called during the mutation phase.
         */
        fun register()

        /**
         * Unregister the external observer. The observer unregistration shouldn't cause
         * the external system to change its behavior in an observable way.
         *
         * This method is called during the mutation phase.
         */
        fun unregister()
    }

    interface ExternalSubscription {
        /**
         * Stop the external event source.
         *
         * This method is called during the mutation phase.
         */
        fun stop()
    }

    fun listen(
        listener: Listener<EventT>,
    ): Subscription

    fun <Er> map(
        transform: (EventT) -> Er,
    ): EventStream<Er>

    fun <TransformedEventT : Any> mapNotNull(
        transform: (EventT) -> TransformedEventT?,
    ): EventStream<TransformedEventT>

    fun filter(
        predicate: (EventT) -> Boolean,
    ): EventStream<EventT>

    context(momentContext: MomentContext) fun take(
        count: Int,
    ): EventStream<EventT>

    context(momentContext: MomentContext) fun next(): Future<EventT>

    // This stinks
    fun forEachUnmanaged(
        effect: (EventT) -> Unit,
    )

    fun <T : Any> pipe(
        target: T,
        forward: (T, EventT) -> Unit,
    ): Subscription
}

fun <E> EventStream<E>.filterAt(
    predicate: context(MomentContext) (E) -> Boolean,
): EventStream<E> = FilterEventStream(
    source = this,
    predicate = predicate,
)

context(momentContext: MomentContext) fun <E> EventStream<E>.single(): EventStream<E> = SingleEventStream.construct(
    source = this,
)

fun <E> EventStream<E>.units(): EventStream<Unit> = map { }

fun <E, Er> EventStream<E>.mapExecuting(
    transform: context(ActionContext) (E) -> Er,
): Effect<EventStream<Er>> = object : Effect<EventStream<Er>> {
    context(actionContext: ActionContext) override fun start(): Effective<EventStream<Er>> =
        MapExecutingEventStream.start(
            source = this@mapExecuting,
            transform = transform,
        )
}

fun <EventT, TransformedEventT> EventStream<EventT>.mapAt(
    transform: context(MomentContext) (EventT) -> TransformedEventT,
): EventStream<TransformedEventT> = MapEventStream(
    source = this,
    transform = transform,
)

fun <E> EventStream<E>.forEach(
    action: context(ActionContext) (E) -> Unit,
): Trigger = object : TriggerBase() {
    context(actionContext: ActionContext) override fun jumpStart(): Effect.Handle = ForEachEffectHandle.construct(
        source = this@forEach,
        action = action,
    )
}

context(actionContext: ActionContext) fun <E> EventStream<E>.forward(
    update: (E) -> Unit,
): Effect.Handle {
    TODO() // The other most low-level ReactionContext operation?
}

fun <E : Any> EventStream<E?>.filterNotNull(): EventStream<E> = mapNotNull { it }

context(momentContext: MomentContext) fun <E : Any> EventStream<E?>.takeUntilNull(): EventStream<E> =
    TakeUntilNullEventStream.construct(
        source = this,
    )

fun <E> EventStream<E>.mergeWith(
    other: EventStream<E>,
): EventStream<E> = EventStream.merge(
    source1 = this,
    source2 = other,
)

fun <E> EventStream<*>.cast(): EventStream<E> {
    @Suppress("UNCHECKED_CAST") return this as EventStream<E>
}

// TODO: Nuke
fun <E> EventStream<E>.holdUnmanaged(
    initialValue: E,
): Cell<E> = HoldCell(
    initialValue = initialValue,
    newValues = this,
)

context(momentContext: MomentContext) fun <E> EventStream<E>.hold(
    initialValue: E,
): Cell<E> = HoldCellNg.create(
    initialValue = initialValue,
    newValues = this,
)

context(momentContext: MomentContext) fun <V, R> EventStream<V>.accum(
    initialValue: R,
    transform: (previousValue: R, newEvent: V) -> R,
): Cell<R> = Cell.selfLooped(
    placeholderValue = initialValue,
) { loopedCell ->
    map { newEvent ->
        transform(
            loopedCell.currentValueUnmanaged,
            newEvent,
        )
    }.hold(initialValue = initialValue)
}

fun <V, R> EventStream<V>.accumUnmanaged(
    initialValue: R,
    transform: (previousValue: R, newEvent: V) -> R,
): Cell<R> = Cell.selfLooped(
    placeholderValue = initialValue,
) { loopedCell ->
    map { newEvent ->
        transform(
            loopedCell.currentValueUnmanaged,
            newEvent,
        )
    }.holdUnmanaged(initialValue = initialValue)
}

fun <E> EventStream<Any?>.fetch(
    getValue: () -> E,
): Cell<E> = HoldCell(
    initialValue = getValue(),
    newValues = map { getValue() },
)

context(momentContext: MomentContext) fun <ValueT> EventStream<ValueT>.newest(): Future<Cell<ValueT>> =
    next().mapAt { firstValue ->
        hold(initialValue = firstValue)
    }

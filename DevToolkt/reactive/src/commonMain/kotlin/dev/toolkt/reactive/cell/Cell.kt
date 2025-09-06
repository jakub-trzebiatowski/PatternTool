package dev.toolkt.reactive.cell

import dev.toolkt.reactive.Subscription
import dev.toolkt.reactive.effect.ActionContext
import dev.toolkt.reactive.effect.Effect
import dev.toolkt.reactive.effect.Effective
import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.effect.Trigger
import dev.toolkt.reactive.effect.interrupted
import dev.toolkt.reactive.effect.map
import dev.toolkt.reactive.event_stream.EventStream
import dev.toolkt.reactive.event_stream.forEach
import dev.toolkt.reactive.event_stream.hold
import dev.toolkt.reactive.event_stream.mapExecuting
import dev.toolkt.reactive.event_stream.takeUntilNull

sealed class Cell<out ValueT> {
    data class Change<out ValueT>(
        val oldValue: ValueT,
        val newValue: ValueT,
    )

    companion object {
        context(momentContext: MomentContext) fun <ValueT, ResultT> looped(
            placeholderValue: ValueT,
            block: (Cell<ValueT>) -> Pair<ResultT, Cell<ValueT>>,
        ): ResultT = EventStream.looped { loopedEventStream ->
            val loopedCell = loopedEventStream.hold(
                initialValue = placeholderValue,
            )

            val (result, finalCell) = block(loopedCell)

            Pair(result, finalCell.newValues)
        }

        context(momentContext: MomentContext) fun <ValueT> selfLooped(
            placeholderValue: ValueT,
            block: (Cell<ValueT>) -> Cell<ValueT>,
        ): Cell<ValueT> = looped(
            placeholderValue = placeholderValue,
            block = { loopedCell ->
                Pair(loopedCell, block(loopedCell))
            },
        )

        fun <ValueT1, ValueT2, ResultT> map2(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            transform: (ValueT1, ValueT2) -> ResultT,
        ): Cell<ResultT> = Map2Cell(
            source1 = cell1,
            source2 = cell2,
            transform = transform,
        )

        fun <ValueT1, ValueT2, ValueT3, ResultT> map3(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> ResultT,
        ): Cell<ResultT> = Map3Cell(
            source1 = cell1,
            source2 = cell2,
            source3 = cell3,
            transform = transform,
        )

        fun <ValueT1, ValueT2, ValueT3, ValueT4, ResultT> map4(
            cell1: Cell<ValueT1>,
            cell2: Cell<ValueT2>,
            cell3: Cell<ValueT3>,
            cell4: Cell<ValueT4>,
            transform: (ValueT1, ValueT2, ValueT3, ValueT4) -> ResultT,
        ): Cell<ResultT> = Map4Cell(
            source1 = cell1,
            source2 = cell2,
            source3 = cell3,
            source4 = cell4,
            transform = transform,
        )

        fun <ValueT> switch(
            nestedCell: Cell<Cell<ValueT>>,
        ): Cell<ValueT> = SwitchCell(
            nestedCell = nestedCell,
        )

        fun <ResultT1, ResultT2> zip2(
            cell1: Cell<ResultT1>,
            cell2: Cell<ResultT2>,
        ): Cell<Pair<ResultT1, ResultT2>> = cell1.switchOf { value1 ->
            cell2.map { value2 ->
                Pair(value1, value2)
            }
        }

        fun <ValueT> of(
            value: ValueT,
        ): Cell<ValueT> = ConstCell(constValue = value)

        fun <ValueT> actuate(
            effectCell: Cell<Effect<ValueT>>,
        ): Effect<Cell<ValueT>> = object : Effect<Cell<ValueT>> {
            context(actionContext: ActionContext) override fun start(): Effective<Cell<ValueT>> {
                val (initialValue, initialEffectHandle) = effectCell.sample().start()

                return EventStream.looped { loopedNewEffectHandles: EventStream<Effect.Handle> ->
                    val handleCell = loopedNewEffectHandles.hold(
                        initialValue = initialEffectHandle,
                    )

                    val (newValueEffectives, newValuesHandle) = effectCell.newValues.mapExecuting { newEffect ->
                        val previousEffectHandle = handleCell.sample()

                        previousEffectHandle.end()
                        newEffect.start()
                    }.start()

                    val newValues = newValueEffectives.map { it.result }

                    val valueCell: Cell<ValueT> = newValues.hold(initialValue)

                    val combinedHandle = Effect.Handle.combine(
                        newValuesHandle,
                        Effect.Handle.current(handleCell),
                    )

                    val newEffectHandles = newValueEffectives.map { it.handle }

                    Pair(
                        Effective(
                            result = valueCell,
                            handle = combinedHandle,
                        ),
                        newEffectHandles,
                    )
                }
            }
        }

        fun activate(
            triggerCell: Cell<Trigger>,
        ): Trigger = actuate(
            effectCell = triggerCell,
        ).map { }
    }

    abstract val newValues: EventStream<ValueT>

    abstract context(momentContext: MomentContext) fun sample(): ValueT

    abstract val currentValueUnmanaged: ValueT

    abstract val changes: EventStream<Change<ValueT>>

    abstract fun <ResultT> map(
        transform: (ValueT) -> ResultT,
    ): Cell<ResultT>

    context(momentContext: MomentContext) fun <ResultT> mapAt(
        transform: context(MomentContext) (ValueT) -> ResultT,
    ): Cell<ResultT> = MapAtCell.construct(
        source = this,
        transform = transform,
    )

    fun <ResultT> mapExecuting(
        transform: context(ActionContext) (ValueT) -> ResultT,
    ): Effect<Cell<ResultT>> = Effect.prepared {
        val initialTransformedValue = transform(sample())

        newValues.mapExecuting(transform).map { newTransformedValues ->
            newTransformedValues.hold(
                initialValue = initialTransformedValue,
            )
        }
    }

    abstract fun calm(): Cell<ValueT>

    abstract fun <T : Any> form(
        create: (ValueT) -> T,
        update: (T, ValueT) -> Unit,
    ): Pair<T, Subscription>

    fun <T : Any> formAndForget(
        create: (ValueT) -> T,
        update: (T, ValueT) -> Unit,
    ): T {
        val (target, _) = form(create, update)

        // Forget the subscription, relying purely on garbage collection
        return target
    }

    /**
     * Weak bind (!)
     * TODO: Better comment, consistent naming?
     */
    abstract fun <T : Any> bind(
        target: T,
        update: (T, ValueT) -> Unit,
    ): Subscription

    fun <T : Any> bindAndForget(
        target: T,
        update: (T, ValueT) -> Unit,
    ) {
        bind(
            target = target,
            update = update,
        )
    }

    fun <ResultT> switchOf(
        transform: (ValueT) -> Cell<ResultT>,
    ): Cell<ResultT> = switch(
        nestedCell = map(transform),
    )

    fun <Er> divertOf(
        transform: (ValueT) -> EventStream<Er>,
    ): EventStream<Er> = EventStream.divert(
        nestedEventStream = map(transform),
    )
}

fun <ValueT> Cell<ValueT>.forEach(
    action: context(ActionContext) (ValueT) -> Unit,
): Trigger = Trigger.prepared {
    action(sample())

    newValues.forEach { newValue ->
        action(newValue)
    }
}

/**
 * @return An effect:
 *
 * Once triggered, binds this cell to [targetCell] (until the effect is cancelled).
 */
fun <ValueT> Cell<ValueT>.forwardTo(
    targetCell: MutableCell<ValueT>,
): Trigger = forEach { newValue ->
    targetCell.set(newValue = newValue)
}

/**
 * @return An effect:
 *
 * Once triggered, binds this cell to [targetCell] (until [doDisconnect] emits an event, or the effect is cancelled).
 */
fun <ValueT> Cell<ValueT>.forwardToUntil(
    targetCell: MutableCell<ValueT>,
    doDisconnect: EventStream<Unit>,
): Trigger = forwardTo(
    targetCell = targetCell,
).interrupted(
    doInterrupt = doDisconnect,
)

fun <ValueT> Cell<Cell<ValueT>>.switch(outerCell) = switchOf { it }

fun <ValueT : Any, ResultT : Any> Cell<ValueT?>.mapNotNull(
    transform: (ValueT) -> ResultT,
): Cell<ResultT?> = map {
    when (it) {
        null -> null
        else -> transform(it)
    }
}

context(momentContext: MomentContext) fun <ValueT : Any> Cell<ValueT?>.separateNonNull(): Cell<Cell<ValueT>?> =
    this.map { value ->
        when (value) {
            null -> null
            else -> newValues.takeUntilNull().hold(value)
        }
    }

fun <ValueT, T : Any> Cell<ValueT>.bindNested(
    target: T,
    bindInner: (T, ValueT) -> Subscription,
): Subscription = object : Subscription {
    private var innerSubscription = bindInner(
        target,
        currentValueUnmanaged,
    )

    private val outerSubscription = bind(
        target = target,
        update = { it, newValue ->
            innerSubscription.cancel()
            innerSubscription = bindInner(it, newValue)
        },
    )

    override fun cancel() {
        outerSubscription.cancel()
        innerSubscription.cancel()
    }
}

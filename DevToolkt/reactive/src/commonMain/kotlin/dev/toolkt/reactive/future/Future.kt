package dev.toolkt.reactive.future

import dev.toolkt.reactive.cell.Cell
import dev.toolkt.reactive.cell.switch
import dev.toolkt.reactive.event_stream.EventStream
import dev.toolkt.reactive.effect.ActionContext
import dev.toolkt.reactive.effect.Effect
import dev.toolkt.reactive.effect.MomentContext
import dev.toolkt.reactive.effect.map

abstract class Future<out ResultT> {
    sealed class State<out ResultT> {
        abstract fun <TransformedResultT> map(
            transform: (ResultT) -> TransformedResultT,
        ): State<TransformedResultT>
    }

    data object Pending : State<Nothing>() {
        override fun <TransformedResultT> map(
            transform: (Nothing) -> TransformedResultT,
        ): State<TransformedResultT> = Pending
    }

    data class Fulfilled<out ResultT>(
        val result: ResultT,
    ) : State<ResultT>() {
        override fun <TransformedResultT> map(
            transform: (ResultT) -> TransformedResultT,
        ): State<TransformedResultT> = Fulfilled(
            result = transform(result),
        )
    }

    object Hang : Future<Nothing>() {
        override val state: Cell<State<Nothing>> = Cell.Companion.of(Pending)

        override val currentStateUnmanaged: State<Nothing> = Pending

        override fun <Vr> map(transform: (Nothing) -> Vr): Future<Vr> = Hang
    }

    data class Prefilled<ResultT>(
        val constResult: ResultT,
    ) : Future<ResultT>() {
        private val fulfilledState: Fulfilled<ResultT>
            get() = Fulfilled(result = constResult)

        override val state: Cell<State<ResultT>> = Cell.of(fulfilledState)

        override val currentStateUnmanaged: State<ResultT> = fulfilledState

        override fun <Vr> map(transform: (ResultT) -> Vr): Future<Vr> = Prefilled(
            constResult = transform(constResult),
        )
    }

    companion object {
        fun <ResultT> of(
            constResult: ResultT,
        ): Future<ResultT> = Prefilled(constResult)

        fun <ResultT> join(
            future: Future<Future<ResultT>>,
        ): Future<ResultT> = PlainFuture(
            state = future.state.switchOf { outerStateNow ->
                when (outerStateNow) {
                    is Fulfilled<Future<ResultT>> -> outerStateNow.result.state

                    Pending -> Cell.of(Pending)
                }
            },
        )

        context(momentContext: MomentContext) fun <
                ResultT,
                SpecificResultT1 : ResultT,
                SpecificResultT2 : ResultT,
                > oscillate2(
            initialValue: SpecificResultT1,
            switchPhase1: context(MomentContext) (SpecificResultT1) -> Future<SpecificResultT2>,
            switchPhase2: context(MomentContext) (SpecificResultT2) -> Future<SpecificResultT1>,
        ): Cell<ResultT> = object {
            context(momentContext: MomentContext) fun enterPhase1(
                value1: SpecificResultT1,
            ): Cell<ResultT> = enterPhaseX(
                valueX = value1,
                selectNextValueFutureX = switchPhase1,
                enterPhaseY = { enterPhase2(it) },
            )

            context(momentContext: MomentContext) fun enterPhase2(
                value2: SpecificResultT2,
            ): Cell<ResultT> = enterPhaseX(
                valueX = value2,
                selectNextValueFutureX = switchPhase2,
                enterPhaseY = { enterPhase1(it) },
            )

            private inline fun <V, Vx : V, Vy> enterPhaseX(
                valueX: Vx,
                selectNextValueFutureX: context(MomentContext) (Vx) -> Future<Vy>,
                crossinline enterPhaseY: context(MomentContext) (Vy) -> Cell<V>,
            ): Cell<V> = selectNextValueFutureX(valueX).mapAt { valueY ->
                enterPhaseY(valueY)
            }.placeholdStatic(
                placeholderValue = valueX,
            )
        }.enterPhase1(
            value1 = initialValue,
        )

        context(momentContext: MomentContext) fun <V> deflect(
            initialValue: V,
            selectNextValueFuture: context(MomentContext) (value: V) -> Future<V>,
        ): Cell<V> {
            context(momentContext: MomentContext) fun recurse(
                firstValue: V,
            ): Cell<V> = selectNextValueFuture(firstValue).mapAt { nextValue ->
                recurse(nextValue)
            }.placeholdStatic(
                placeholderValue = initialValue,
            )

            return recurse(
                firstValue = initialValue,
            )
        }
    }

    fun unit(): Future<Unit> = map { }

    @Suppress("FunctionName")
    fun null_(): Future<Nothing?> = map { null }

    val onFulfilled: EventStream<Fulfilled<ResultT>>
        get() = state.newValues.mapNotNull { (it as? Future.Fulfilled<ResultT>) }

    val onResult: EventStream<ResultT>
        get() = state.newValues.mapNotNull { (it as? Future.Fulfilled<ResultT>)?.result }

    abstract val state: Cell<State<ResultT>>

    abstract val currentStateUnmanaged: State<ResultT>

    abstract fun <Vr> map(
        transform: (ResultT) -> Vr,
    ): Future<Vr>

    context(momentContext: MomentContext) fun <Vr> mapAt(
        transform: context(MomentContext) (ResultT) -> Vr,
    ): Future<Vr> = PlainFuture(
        state = state.mapAt {
            when (it) {
                is Fulfilled<ResultT> -> Fulfilled(
                    result = transform(it.result),
                )

                Pending -> Pending
            }
        },
    )

    fun <Vr> mapExecuting(
        transform: context(ActionContext) (ResultT) -> Vr,
    ): Effect<Future<Vr>> = state.mapExecuting { stateNow ->
        when (stateNow) {
            is Fulfilled<ResultT> -> Fulfilled(
                result = transform(stateNow.result),
            )

            Pending -> Pending
        }
    }.map { stateCell ->
        PlainFuture(state = stateCell)
    }
}

val <V> Future<V>.resultOrNull: Cell<V?>
    get() = state.map {
        when (it) {
            is Future.Fulfilled<V> -> it.result
            Future.Pending -> null
        }
    }

fun <V, R> Future<V>.joinOf(
    transform: (V) -> Future<R>,
): Future<R> = Future.join(map(transform))

fun <V> Future<V>.placehold(placeholderValue: V): Cell<V> = resultOrNull.map {
    it ?: placeholderValue
}

fun <V> Future<Cell<V>>.placeholdStatic(
    placeholderValue: V,
): Cell<V> = placehold(
    Cell.of(placeholderValue),
).switch(outerCell)

fun <ValueT, TransformedValueT> Future<ValueT>.actuateOf(
    transform: (ValueT) -> Effect<TransformedValueT>,
): Effect<Future<TransformedValueT>> {
    TODO()
}

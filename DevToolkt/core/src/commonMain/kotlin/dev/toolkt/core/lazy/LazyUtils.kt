package dev.toolkt.core.lazy

object LazyUtils {
    fun <ValueT : Any, ResultT> looped(
        block: (Lazy<ValueT>) -> Pair<ResultT, ValueT>,
    ): ResultT {
        val loopedLazy = LoopedLazy<ValueT>()

        val (result, value) = block(loopedLazy)

        loopedLazy.loop(value)

        return result
    }
}

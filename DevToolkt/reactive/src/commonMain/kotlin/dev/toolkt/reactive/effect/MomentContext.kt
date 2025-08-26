package dev.toolkt.reactive.effect

import dev.toolkt.reactive.Transaction

interface MomentContext {
    val transaction: Transaction
}

object Moments {
    fun <ResultT> external(
        block: context(MomentContext) () -> ResultT,
    ): ResultT = Actions.external(
        block = block,
    )
}

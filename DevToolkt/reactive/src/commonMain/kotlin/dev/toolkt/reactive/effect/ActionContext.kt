package dev.toolkt.reactive.effect

import dev.toolkt.reactive.Transaction

interface ActionContext : MomentContext {
    /**
     * Currently this includes both proper state mutation (e.g. MutableCell internal state) and signaling network
     * mutations (e.g. adding / removing stream listeners)
     */
    fun enqueueMutation(
        mutate: () -> Unit,
    )
}

object Actions {
    fun <ResultT> external(
        block: context(ActionContext) () -> ResultT,
    ): ResultT = Transaction.executeAll(
        firstBlock = { transaction ->
            return@executeAll with(transaction) {
                block()
            }
        },
    )

    context(momentContext: MomentContext) fun <ResultT> local(
        block: context(ActionContext) () -> ResultT,
    ): ResultT = with(momentContext.transaction) {
        block()
    }

    context(actionContext: ActionContext) fun mutate(
        mutate: () -> Unit,
    ) {
        actionContext.enqueueMutation(
            mutate = mutate,
        )
    }
}

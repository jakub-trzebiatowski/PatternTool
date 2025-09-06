package dev.toolkt.reactive_v4

class Transaction private constructor() {
    private enum class State {
        Propagating, Mutating, Closed,
    }

    internal interface ProbingContext {
        fun enqueueReset(
            block: (context: ResettingContext) -> Unit,
        )
    }

    internal interface PropagationContext : ProbingContext {
        fun enqueueRewiring(
            block: (context: RewiringContext) -> Unit,
        )

        fun enqueueMutation(
            block: (context: MutationContext) -> Unit,
        )

    }


    internal interface RewiringContext

    internal data object MutationContext

    internal interface ResettingContext

    companion object {
        fun <ResultT> execute(
            block: context (MomentContext) () -> ResultT,
        ): ResultT = propagate { propagationContext ->
            with(propagationContext.wrap()) {
                block()
            }
        }

        internal fun <ResultT> rewire(
            block: (RewiringContext) -> ResultT,
        ): ResultT = TODO()

        internal fun <ResultT> propagate(
            block: (PropagationContext) -> ResultT,
        ): ResultT = Transaction().let { self ->
            val result = block(self.propagationContext)

            self.finish()

            result
        }
    }

    private val propagationContext: PropagationContext
        get() = object : PropagationContext {
            override fun enqueueRewiring(
                block: (RewiringContext) -> Unit,
            ) {
                this@Transaction.enqueueMutation {
                    block(rewiringContext)
                }
            }

            override fun enqueueMutation(
                block: (MutationContext) -> Unit,
            ) {
                this@Transaction.enqueueMutation {
                    block(MutationContext)
                }
            }

            override fun enqueueReset(
                block: (ResettingContext) -> Unit,
            ) {
                TODO("Not yet implemented")
            }
        }

    private val rewiringContext: RewiringContext
        get() = object : RewiringContext {}

    private var state = State.Propagating

    private val enqueuedMutations = mutableListOf<() -> Unit>()

    private fun enqueueMutation(
        mutate: () -> Unit,
    ) {
        if (state == State.Closed) {
            throw IllegalStateException("Transaction is already closed")
        }

        enqueuedMutations.add(mutate)
    }

    private fun finish() {
        if (state != State.Propagating) {
            throw IllegalStateException("Transaction is not in the propagation state")
        }

        state = State.Mutating

        enqueuedMutations.forEach { mutate ->
            mutate()
        }

        state = State.Closed
    }
}

internal fun Transaction.PropagationContext.wrap(): MomentContext {
    TODO()
}

// TODO: Nuke (eventually)
object Moments {
    fun <ResultT> external(
        block: context (MomentContext) () -> ResultT,
    ): ResultT = Transaction.execute(block)
}

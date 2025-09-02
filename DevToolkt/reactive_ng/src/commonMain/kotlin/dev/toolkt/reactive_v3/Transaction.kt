package dev.toolkt.reactive_v3

import dev.toolkt.reactive_v3.Transaction.Companion.propagate

class Transaction private constructor() {
    private enum class State {
        Propagating, Mutating, Closed,
    }

    internal interface PropagationContext {
        fun enqueueRewiring(
            block: (context: RewiringContext) -> Unit,
        )

        fun enqueueMutation(
            block: (context: MutationContext) -> Unit,
        )
    }

    internal interface RewiringContext {
        data object External : RewiringContext {
            override fun enqueueMutation(block: (MutationContext) -> Unit) {
                TODO("????")
            }
        }

        fun enqueueMutation(
            block: (context: MutationContext) -> Unit,
        )
    }

    internal data object MutationContext

    companion object {
        fun <ResultT> execute(
            block: context (MomentContext) () -> ResultT,
        ): ResultT = propagate { propagationContext ->
            with(
                MomentContext(
                    propagationContext = propagationContext,
                ),
            ) {
                block()
            }
        }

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
        }

    private val rewiringContext: RewiringContext
        get() = object : RewiringContext {
            override fun enqueueMutation(
                block: (MutationContext) -> Unit,
            ) {
                this@Transaction.enqueueMutation {
                    block(MutationContext)
                }
            }
        }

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

// TODO: Nuke (eventually)
object Moments {
    fun <ResultT> external(
        block: context (MomentContext) () -> ResultT,
    ): ResultT = Transaction.execute(block)
}

package dev.toolkt.reactive_v2

class Transaction private constructor() {
    private enum class State {
        Propagating, Mutating, Closed,
    }

    internal interface RewiringContext {
        data object External : RewiringContext
    }

    companion object {
        fun <ResultT> execute(
            block: context (MomentContext) () -> ResultT,
        ): ResultT = Transaction().let { self ->
            val result = block(self.momentContext)

            self.finish()

            result
        }
    }

    internal val momentContext: MomentContext
        get() = MomentContext(transaction = this)

    private var state = State.Propagating

    private val enqueuedMutations = mutableListOf<() -> Unit>()

    internal fun enqueueMutation(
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

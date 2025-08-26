package dev.toolkt.reactive

import dev.toolkt.reactive.effect.ActionContext

class Transaction private constructor(
    private val followupQueue: FollowupQueue,
) : ActionContext {
    private enum class State {
        Ongoing,
        Finished,
    }

    private class FollowupQueue {
        private val queue = ArrayDeque<(Transaction) -> Unit>()

        fun enqueueFollowup(
            followupBlock: (Transaction) -> Unit,
        ) {
            queue.addLast(followupBlock)
        }

        fun dequeueFollowup(): ((Transaction) -> Unit)? = queue.removeFirstOrNull()
    }

    companion object {
        internal fun <ResultT> executeAll(
            firstBlock: (Transaction) -> ResultT,
        ): ResultT {
            val followupQueue = FollowupQueue()

            return executeSingle(
                followupQueue = followupQueue,
                block = firstBlock,
            ).also { result ->
                while (true) {
                    val followupBlock = followupQueue.dequeueFollowup() ?: break

                    executeSingle(
                        followupQueue = followupQueue,
                        block = followupBlock,
                    )
                }
            }
        }

        private fun <ResultT> executeSingle(
            followupQueue: FollowupQueue,
            block: (Transaction) -> ResultT,
        ): ResultT = Transaction(
            followupQueue = followupQueue,
        ).let {
            val result = block(it)

            it.finish()

            result
        }
    }

    private var state = State.Ongoing

    private val enqueuedMutations = mutableListOf<() -> Unit>()

    fun finish() {
        if (state == State.Finished) {
            throw IllegalStateException("Transaction already finished")
        }

        enqueuedMutations.forEach { mutate ->
            mutate()
        }

        state = State.Finished
    }

    override val transaction: Transaction
        get() = this

    override fun enqueueMutation(mutate: () -> Unit) {
        if (state == State.Finished) {
            throw IllegalStateException("Transaction already finished")
        }

        enqueuedMutations.add(mutate)
    }

    /**
     * Enqueues a follow-up operation to be executed in a new transaction right
     * after the current transaction.
     *
     * @param followup The follow-up operation to be executed in the followup transaction's propagation phase
     */
    fun enqueueFollowup(
        followup: (Transaction) -> Unit,
    ) {
        if (state == State.Finished) {
            throw IllegalStateException("Transaction already finished")
        }

        followupQueue.enqueueFollowup(
            followupBlock = followup,
        )
    }
}
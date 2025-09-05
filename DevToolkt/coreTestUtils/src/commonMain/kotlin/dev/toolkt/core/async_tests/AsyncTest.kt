package dev.toolkt.core.async_tests

abstract class AsyncTest {
    data class Result(
        val test: AsyncTest,
        val status: Status,
    )

    sealed interface Status {
        fun toPrintableString(): String
    }

    data object Passed : Status {
        override fun toPrintableString(): String = "Passed ✅"
    }

    data class Failed(
        val throwable: Throwable,
    ) : Status {
        override fun toPrintableString(): String = "Failed ❌"
    }

    suspend fun run(): Result {
        val status = try {
            execute()

            Passed
        } catch (throwable: Throwable) {
            Failed(throwable = throwable)
        }

        return Result(
            test = this,
            status = status,
        )
    }

    protected abstract suspend fun execute()
}

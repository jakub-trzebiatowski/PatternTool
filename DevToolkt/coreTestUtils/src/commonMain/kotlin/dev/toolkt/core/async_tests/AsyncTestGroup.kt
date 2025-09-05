package dev.toolkt.core.async_tests

import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

abstract class AsyncTestGroup {
    data class Result(
        val group: AsyncTestGroup,
        val testResults: List<AsyncTest.Result>,
    ) {
        val didSucceed: Boolean
            get() = testResults.all { testResult ->
                testResult.status is AsyncTest.Passed
            }
    }

    suspend fun run(): Result = coroutineScope {
        val testResults = tests.map { test ->
            println(">>> Executing async test ${test::class.qualifiedName}...")

            async {
                test.run()
            }
        }.awaitAll()

        return@coroutineScope Result(
            group = this@AsyncTestGroup,
            testResults = testResults,
        )
    }

    protected abstract val tests: List<AsyncTest>
}

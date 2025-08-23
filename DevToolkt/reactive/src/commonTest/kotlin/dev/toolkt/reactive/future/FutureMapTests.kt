package dev.toolkt.reactive.future

import dev.toolkt.reactive.test_utils.EventStreamVerifier
import kotlin.test.Test
import kotlin.test.assertEquals

class FutureMapTests {
    @Test
    fun testMap() {
        val futureCompleter = FutureCompleter.createExternally<Int>()

        val mapFuture = futureCompleter.map { "$it" }

        val onResultVerifier = EventStreamVerifier.listenForever(eventStream = mapFuture.onResult)

        assertEquals(
            expected = Future.Pending,
            actual = mapFuture.currentStateUnmanaged,
        )

        futureCompleter.completeExternally(1)

        assertEquals(
            expected = listOf("1"),
            actual = onResultVerifier.removeReceivedEvents(),
        )

        assertEquals(
            expected = Future.Fulfilled(
                result = "1",
            ),
            actual = mapFuture.currentStateUnmanaged,
        )
    }
}

package dev.toolkt.reactive_v3.event_stream

import dev.toolkt.core.async_tests.AsyncTest
import dev.toolkt.core.async_tests.AsyncTestGroup
import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.test_utils.awaitCollection
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.event_stream.test_utils.EventEmitter
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

data object EventStreamHoldGarbageCollectionTestGroup : AsyncTestGroup() {
    override val tests = listOf(
        NonSubscribedTest,
    )

    data object NonSubscribedTest : AsyncTest() {
        override suspend fun execute() {
            val eventEmitter = EventEmitter.createExternally<Int>()

            // Create a `hold` cell that will not have any listeners at all
            val unlistenedHoldCellWeakRef = PlatformWeakReference(
                Transaction.execute {
                    eventEmitter.hold(1)
                },
            )

            assertEquals(
                expected = 1,
                actual = eventEmitter.listenerCount,
            )

            unlistenedHoldCellWeakRef.awaitCollection(
                tag = "NonSubscribedTest/unlistenedHoldCell",
            )

            assertNull(
                actual = unlistenedHoldCellWeakRef.get(),
            )

            assertEquals(
                expected = 0,
                actual = eventEmitter.listenerCount,
            )
        }
    }
}

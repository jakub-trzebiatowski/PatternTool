package dev.toolkt.reactive_v2

import dev.toolkt.core.async_tests.GarbageCollectionPressureTestSuite
import dev.toolkt.core.async_tests.runTestAsyncSuite
import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v2.event_stream.EventStreamHoldGarbageCollectionTestGroup
import kotlin.test.Test
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

data object ReactiveGarbageCollectionTestSuite : GarbageCollectionPressureTestSuite() {
    override val timeout: Duration = 10.seconds

    override val groups = listOf(
        EventStreamHoldGarbageCollectionTestGroup,
    )
}

class GarbageCollectionTests {
    @Test
    fun testGarbageCollection() = runTestAsyncSuite(
        suite = ReactiveGarbageCollectionTestSuite,
    )
}

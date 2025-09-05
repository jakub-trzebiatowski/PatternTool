package dev.toolkt.reactive_v3

import dev.toolkt.core.async_tests.GarbageCollectionPressureTestSuite
import dev.toolkt.core.async_tests.runTestAsyncSuite
import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive_v3.cell.CellSwitchTests
import dev.toolkt.reactive_v3.event_stream.EventStreamHoldTests
import kotlin.test.Test
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class MemoryUtilizationTests {
    private data object TestSuite : GarbageCollectionPressureTestSuite() {
        override val timeout: Duration = 10.seconds

        override val groups = listOf(
            EventStreamHoldTests.MemoryUtilizationTestGroup,
            CellSwitchTests.MemoryUtilizationTestGroup,
        )
    }

    @Test
    fun testMemoryUtilization() = runTestAsyncSuite(
        suite = TestSuite,
    )
}

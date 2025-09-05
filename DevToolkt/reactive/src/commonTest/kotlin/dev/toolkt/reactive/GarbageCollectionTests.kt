package dev.toolkt.reactive

import dev.toolkt.core.async_tests.GarbageCollectionPressureTestSuite
import dev.toolkt.core.async_tests.runTestAsyncSuite
import dev.toolkt.core.platform.test_utils.runTestDefault
import dev.toolkt.reactive.effect.EffectGarbageCollectionTestGroup
import dev.toolkt.reactive.event_stream.EventStreamHoldGarbageCollectionTestGroup
import dev.toolkt.reactive.event_stream.EventStreamMapAtGarbageCollectionTestGroup
import dev.toolkt.reactive.event_stream.EventStreamSingleGarbageCollectionTestGroup
import kotlin.test.Test
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

data object ReactiveGarbageCollectionTestSuite : GarbageCollectionPressureTestSuite() {
    override val timeout: Duration = 10.seconds

    override val groups = listOf(
        EventStreamSingleGarbageCollectionTestGroup,
        EventStreamHoldGarbageCollectionTestGroup,
        EventStreamMapAtGarbageCollectionTestGroup,
        EffectGarbageCollectionTestGroup,
    )
}

class GarbageCollectionTests {
    @Test
    fun testGarbageCollection() = runTestAsyncSuite(
        suite = ReactiveGarbageCollectionTestSuite,
    )
}

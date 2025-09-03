package dev.toolkt.reactive_v3.event_stream.test_utils

import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.OperatedEventStream

@Suppress("TestFunctionName")
fun <EventT> FakeEventStreamSource(): EventStream<EventT> = OperatedEventStream(
    impl = TODO(),
)

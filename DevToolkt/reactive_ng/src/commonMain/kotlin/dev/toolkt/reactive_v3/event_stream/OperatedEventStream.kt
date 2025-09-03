package dev.toolkt.reactive_v3.event_stream

internal class OperatedEventStream<EventT>(
    val impl: Unit,
) : LiveEventStream<EventT>

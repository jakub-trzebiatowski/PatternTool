package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl
import kotlin.jvm.JvmInline

@JvmInline
internal value class IntermediateEventStream<EventT>(
    internal val impl: EventStreamImpl<EventT>,
) : ProperEventStream<EventT>

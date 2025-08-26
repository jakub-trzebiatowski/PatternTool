package dev.toolkt.reacitve_ng.event_stream_ng

import kotlin.jvm.JvmInline

@JvmInline
value class EventEmitterNg<EventT> private constructor(
    override val impl: EventEmitterImpl<EventT>,
) : EventStreamNg<EventT> {


}

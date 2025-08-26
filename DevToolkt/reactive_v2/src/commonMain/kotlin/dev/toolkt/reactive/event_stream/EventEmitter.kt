package dev.toolkt.reactive.event_stream

import kotlin.jvm.JvmInline

@JvmInline
value class EventEmitter<EventT> private constructor(
    override val impl: EventEmitterImpl<EventT>,
) : EventStream<EventT> {


}

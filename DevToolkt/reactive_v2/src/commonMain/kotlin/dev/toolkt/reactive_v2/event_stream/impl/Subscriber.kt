package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.reactive_v2.PropagationOperation

internal abstract class Subscriber<in EventT> {
    @PropagationOperation
    abstract fun handleEvent(
        event: EventT,
    )
}

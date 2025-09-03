package dev.toolkt.reactive_v3

/**
 * An external event sink that can be integrated with the reactive system.
 * External event sinks are the sink nodes in the propagation DAG.
 */
interface ExternalEventSink<EventT> {
    interface ExternalFlow {
        data object Noop : ExternalFlow {
            override fun stop() {
            }
        }

        @ExternalOperation
        fun stop()
    }

    /**
     * Consume the event, potentially causing the external system to change its
     * behavior in an observable way.
     */
    @ExternalOperation
    fun consumeEvent(
        event: EventT,
    )
}

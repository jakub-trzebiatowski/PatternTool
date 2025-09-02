package dev.toolkt.reactive_v2

import dev.toolkt.reactive_v2.event_stream.EventStream
import dev.toolkt.reactive_v2.event_stream.IntermediateEventStream
import dev.toolkt.reactive_v2.event_stream.impl.ExternalEventStreamImpl

/**
 * An external event source that can be integrated with the reactive system.
 * External event sources are the source nodes in the propagation DAG.
 */
interface ExternalEventSource<EventT> {
    /**
     * An object encapsulating an external listener, observer or similar entity
     * that is ready to be registered in the external event source.
     */
    interface ExternalRegistrar {
        /**
         * Register the external subscriber. The subscriber registration shouldn't cause
         * the external system to change its behavior in an observable way.
         *
         * This method is called during the mutation phase.
         */
        @ExternalOperation
        fun register()

        /**
         * Unregister the external subscriber. The subscriber unregistration shouldn't cause
         * the external system to change its behavior in an observable way.
         *
         * This method is called during the mutation phase.
         */
        @ExternalOperation
        fun unregister()
    }

    /**
     * A handler of events emitted by the external event source.
     */
    interface EventHandler<EventT> {
        /**
         * Handle an event emitted by the external event source, propagating
         * it appropriately within the reactive system.
         */
        @ExternalOperation
        fun handleExternalEvent(
            event: EventT,
        )
    }

    /**
     * Bind the provided [handler] with this event source, allocating any necessary
     * external listeners, observers or similar entities (but not registering them yet).
     * Binding shouldn't cause the external system to change its behavior in an
     * observable way. Binding shouldn't allocate any resources that need explicit
     * disposal.
     */
    @ExternalOperation
    fun bind(
        handler: EventHandler<EventT>,
    ): ExternalRegistrar
}

/**
 * Wrap this external event source into an event stream.
 */
@PureOperation
fun <EventT> ExternalEventSource<EventT>.wrap(): EventStream<EventT> = IntermediateEventStream(
    impl = ExternalEventStreamImpl.bind(externalSource = this),
)

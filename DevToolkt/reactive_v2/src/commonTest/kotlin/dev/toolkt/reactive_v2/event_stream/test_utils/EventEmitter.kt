package dev.toolkt.reactive_v2.event_stream.test_utils

import dev.toolkt.reactive_v2.ExternalEventSource
import dev.toolkt.reactive_v2.MomentContext
import dev.toolkt.reactive_v2.PureOperation
import dev.toolkt.reactive_v2.cell.ProperCell
import dev.toolkt.reactive_v2.event_stream.ProperEventStream
import dev.toolkt.reactive_v2.wrap

// TODO: Rename this eventually to free the name "EventEmitter" for an action-enabled variant
class EventEmitter<EventT> private constructor(
    private val eventDistributor: EventDistributor<EventT>,
) {
    companion object {
        fun <EventT> createExternally(): EventEmitter<EventT> = EventEmitter(
            eventDistributor = EventDistributor()
        )
    }

    fun emitExternally(
        event: EventT,
    ) {
        eventDistributor.distribute(
            event = event,
        )
    }

    @PureOperation
    fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): ProperEventStream<TransformedEventT> = asStream.map(
        transform = transform,
    )

    context(momentContext: MomentContext) fun hold(
        initialValue: EventT,
    ): ProperCell<EventT> = asStream.hold(
        initialValue = initialValue,
    )

    context(momentContext: MomentContext) fun single(): ProperEventStream<EventT> = asStream.single()

    context(momentContext: MomentContext) fun take(
        count: Int,
    ): ProperEventStream<EventT> = asStream.take(
        count = count,
    )

    private val asStream: ProperEventStream<EventT>
        get() = eventDistributor.wrap()

    val hasSubscribers: Boolean
        get() = eventDistributor.hasRegisteredHandlers

    val hasListeners: Boolean
        get() = hasSubscribers
}

private class EventDistributor<EventT> : ExternalEventSource<EventT> {
    private val handlers = mutableSetOf<ExternalEventSource.EventHandler<EventT>>()

    override fun bind(
        handler: ExternalEventSource.EventHandler<EventT>,
    ): ExternalEventSource.ExternalRegistrar = object : ExternalEventSource.ExternalRegistrar {
        override fun register() {
            val wasAdded = handlers.add(handler)

            if (!wasAdded) {
                throw IllegalStateException("Handler is already registered")
            }
        }

        override fun unregister() {
            val wasRemoved = handlers.remove(handler)

            if (!wasRemoved) {
                throw IllegalStateException("Handler was already removed (or never added)")
            }
        }
    }

    fun distribute(
        event: EventT,
    ) {
        handlers.forEach {
            it.handleExternalEvent(event = event)
        }
    }

    val hasRegisteredHandlers: Boolean
        get() = handlers.isNotEmpty()
}

package dev.toolkt.reactive_v4.event_stream.test_utils

import dev.toolkt.reactive_v4.ExternalEventSource
import dev.toolkt.reactive_v4.MomentContext
import dev.toolkt.reactive_v4.PureContext
import dev.toolkt.reactive_v4.PureOperation
import dev.toolkt.reactive_v4.cell.Cell
import dev.toolkt.reactive_v4.event_stream.EventStream
import dev.toolkt.reactive_v4.event_stream.hold
import dev.toolkt.reactive_v4.event_stream.map
import dev.toolkt.reactive_v4.event_stream.single
import dev.toolkt.reactive_v4.event_stream.take
import dev.toolkt.reactive_v4.wrap

// TODO: Rename this eventually to free the name "EventEmitter" for an action-enabled variant
class EventEmitter<EventT> private constructor(
    private val eventDistributor: EventDistributor<EventT>,
) {
    companion object {
        internal fun <EventT> createExternally(): FakeSourceEventStream<EventT> = FakeSourceEventStream()
    }

    fun emitExternally(
        event: EventT,
    ) {
        eventDistributor.distribute(
            event = event,
        )
    }

    context(pureContext: PureContext) fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): EventStream<TransformedEventT> = asStream.map(
        transform = transform,
    )

    context(momentContext: MomentContext) fun hold(
        initialValue: EventT,
    ): Cell<EventT> = asStream.hold(
        initialValue = initialValue,
    )

    context(momentContext: MomentContext) fun single(): EventStream<EventT> = asStream.single()

    context(momentContext: MomentContext) fun take(
        count: Int,
    ): EventStream<EventT> = asStream.take(
        count = count,
    )

    private val asStream: EventStream<EventT>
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

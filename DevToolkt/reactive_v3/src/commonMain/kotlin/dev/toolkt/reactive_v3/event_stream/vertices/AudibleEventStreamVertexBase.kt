package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.StatefulCellVertex
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.OperatedEventStream

// TODO: Rename
internal abstract class AudibleEventStreamVertexBase<EventT> : EventStreamVertex<EventT>() {
    interface Listener<in EventT> {
        // propagation phase
        fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        )

        // rewiring phase
        fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        )
    }

    abstract class WeakListener<TargetT : Any, in EventT>(
        target: TargetT,
    ) : Listener<EventT> {
        private val targetWeakRef = PlatformWeakReference(target)

        final override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            val target = targetWeakRef.get() ?: return

            handleEvent(
                propagationContext = propagationContext,
                target = target,
                event = event,
            )
        }

        final override fun handleRedirection(
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            val target = targetWeakRef.get() ?: return

            handleRedirection(
                target = target,
                targetEventStream = targetEventStream,
            )
        }

        abstract fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            target: TargetT,
            event: EventT,
        )

        abstract fun handleRedirection(
            target: TargetT,
            targetEventStream: EventStreamVertex<EventT>,
        )
    }

    final override fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): EventStreamVertex<TransformedEventT> = MapEventStreamVertex.fresh(
        freshSourceEventStream = this,
        transform = transform,
    )

    final override fun single(
        propagationContext: Transaction.PropagationContext,
    ): EventStreamVertex<EventT> {
        TODO("Not yet implemented")
    }

    final override fun take(
        propagationContext: Transaction.PropagationContext,
        totalCount: Int,
    ): EventStreamVertex<EventT> {
        TODO("Not yet implemented")
    }

    final override fun wrap(): EventStream<EventT> = OperatedEventStream(
        initialVertex = this,
    )

    fun holdEffectively(
        propagationContext: Transaction.PropagationContext,
        initialValue: EventT,
    ): CellVertex<EventT> = StatefulCellVertex.construct(
        propagationContext = propagationContext,
        initialValue = initialValue,
        takenValues = this,
    )

    fun addListener(
        listener: Listener<EventT>,
    ) {
        val wasAdded = listeners.add(listener)

        if (!wasAdded) {
            throw IllegalArgumentException("Listener is already added")
        }

        if (listeners.size == 1) {
            onFirstListenerAdded()
        }
    }

    fun removeListener(
        listener: Listener<EventT>,
    ) {
        val wasRemoved = listeners.remove(listener)

        if (!wasRemoved) {
            throw IllegalArgumentException("Listener is not found")
        }

        if (listeners.size == 0) {
            onLastListenerRemoved()
        }
    }

    private val listeners = platformNativeSetOf<Listener<EventT>>()

    val listenerCount: Int
        get() = listeners.size

    protected fun propagateEvent(
        propagationContext: Transaction.PropagationContext,
        event: EventT,
    ) {
        listeners.forEach { listener ->
            listener.handleEvent(
                propagationContext = propagationContext,
                event = event,
            )
        }
    }

    protected fun terminate() {
        TODO()
    }


    protected fun dispose() {
        TODO()
    }

    protected abstract fun onFirstListenerAdded()

    protected abstract fun onLastListenerRemoved()
}

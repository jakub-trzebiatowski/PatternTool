package dev.toolkt.reactive_v3.event_stream.vertices

import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v3.Entity
import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.vertices.CellVertex
import dev.toolkt.reactive_v3.cell.vertices.StatefulCellVertex
import dev.toolkt.reactive_v3.event_stream.EventStream
import dev.toolkt.reactive_v3.event_stream.OperatedEventStream

// TODO: Rename
internal abstract class AudibleEventStreamVertex<EventT> : EventStreamVertex<EventT>() {
    abstract class Listener<in EventT> : Entity() {
        // propagation phase
        abstract fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        )

        // rewiring phase
        abstract fun handleRedirection(
            rewiringContext: Transaction.RewiringContext,
            targetEventStream: EventStreamVertex<EventT>,
        )
    }

    abstract class WeakListener<TargetT : Any, in EventT>(
        target: TargetT,
    ) : Listener<EventT>() {
        private val targetWeakRef = PlatformWeakReference(target)

        final override fun handleEvent(
            propagationContext: Transaction.PropagationContext,
            event: EventT,
        ) {
            handleEventWeak(
                propagationContext = propagationContext,
                target = targetWeakRef.get(),
                event = event,
            )
        }

        final override fun handleRedirection(
            rewiringContext: Transaction.RewiringContext,
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            handleRedirectionWeak(
                rewiringContext = rewiringContext,
                target = targetWeakRef.get(),
                targetEventStream = targetEventStream,
            )
        }

        abstract fun handleEventWeak(
            propagationContext: Transaction.PropagationContext,
            target: TargetT?,
            event: EventT,
        )

        abstract fun handleRedirectionWeak(
            rewiringContext: Transaction.RewiringContext,
            target: TargetT?,
            targetEventStream: EventStreamVertex<EventT>,
        )
    }

    abstract class ReachingWeakListener<TargetT : Any, in EventT>(
        target: TargetT,
    ) : WeakListener<TargetT, EventT>(
        target = target,
    ) {
        override fun handleEventWeak(
            propagationContext: Transaction.PropagationContext,
            target: TargetT?,
            event: EventT,
        ) {
            handleEventWeakReaching(
                propagationContext = propagationContext,
                target = target ?: return,
                event = event,
            )
        }

        override fun handleRedirectionWeak(
            rewiringContext: Transaction.RewiringContext,
            target: TargetT?,
            targetEventStream: EventStreamVertex<EventT>,
        ) {
            handleRedirectionWeakReaching(
                rewiringContext = rewiringContext,
                target = target ?: return,
                targetEventStream = targetEventStream,
            )
        }

        abstract fun handleEventWeakReaching(
            propagationContext: Transaction.PropagationContext,
            target: TargetT,
            event: EventT,
        )

        abstract fun handleRedirectionWeakReaching(
            rewiringContext: Transaction.RewiringContext,
            target: TargetT,
            targetEventStream: EventStreamVertex<EventT>,
        )
    }

    final override fun <TransformedEventT> map(
        transform: (EventT) -> TransformedEventT,
    ): EventStreamVertex<TransformedEventT> = MapEventStreamVertex.fresh(
        uncheckedSourceEventStream = this,
        transform = transform,
    )

    final override fun single(
        propagationContext: Transaction.PropagationContext,
    ): EventStreamVertex<EventT> = SingleEventStreamVertex.fresh(
        propagationContext = propagationContext,
        uncheckedSourceEventStream = this,
    )

    final override fun take(
        propagationContext: Transaction.PropagationContext,
        totalCount: Int,
    ): EventStreamVertex<EventT> = TakeEventStreamVertex.fresh(
        propagationContext = propagationContext,
        uncheckedSourceEventStream = this,
        totalCount = totalCount,
    )

    final override fun wrap(): EventStream<EventT> = OperatedEventStream(
        initialVertex = this,
    )

    fun holdEffectively(
        propagationContext: Transaction.PropagationContext,
        initialValue: EventT,
    ): CellVertex<EventT> = StatefulCellVertex.construct(
        propagationContext = propagationContext,
        initialValue = initialValue,
        initialTakenValues = this,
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

    protected fun terminate(
        rewiringContext: Transaction.RewiringContext,
    ) {
        listeners.forEach { listener ->
            listener.handleRedirection(
                rewiringContext = rewiringContext,
                targetEventStream = SilentEventStreamVertex,
            )
        }

        listeners.clear()
    }

    protected fun dispose() {
        TODO()
    }

    protected abstract fun onFirstListenerAdded()

    protected abstract fun onLastListenerRemoved()
}

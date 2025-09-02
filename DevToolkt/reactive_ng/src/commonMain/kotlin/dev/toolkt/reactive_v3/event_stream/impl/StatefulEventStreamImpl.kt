package dev.toolkt.reactive_v3.event_stream.impl

import dev.toolkt.reactive_v3.Transaction

internal abstract class StatefulEventStreamImpl<EventT>() : EventStreamImpl<EventT>() {
    interface Constructor<out StatefulEventStreamT : StatefulEventStreamImpl<*>> {
        fun construct(): StatefulEventStreamT
    }

    companion object {
        protected fun <StatefulEventStreamT : StatefulEventStreamImpl<*>> instantiate(
            constructor: Constructor<StatefulEventStreamT>,
            propagationContext: Transaction.PropagationContext,
            initialize: (Transaction.RewiringContext, StatefulEventStreamT) -> Unit,
        ): StatefulEventStreamT = constructor.construct().apply {
            propagationContext.enqueueRewiring { rewiringContext ->
                initialize(rewiringContext, this)
            }
        }
    }

    final override fun resolve(): EventStreamImpl<EventT> = this

    final override val isTerminated: Boolean
        get() = TODO("Not yet implemented")

    final override fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }

    final override fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    ) {
    }
}

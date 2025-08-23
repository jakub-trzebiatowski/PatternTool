package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.effect.ActionContext
import dev.toolkt.reactive.effect.Effective
import dev.toolkt.reactive.toEffectHandle

internal class ActiveExternalEventStream<EventT> private constructor(
    override val vertex: ActiveExternalEventStreamVertex<EventT>,
) : VertexEventStream<EventT>() {
    companion object {
        /**
         * Start the external stream.
         */
        context(actionContext: ActionContext) fun <EventT> start(
            startExternally: (EventStream.Controller<EventT>) -> EventStream.ExternalSubscription,
        ): Effective<ActiveExternalEventStream<EventT>> {
            val (vertex, subscription) = ActiveExternalEventStreamVertex.start(
                transaction = actionContext.transaction,
                startExternally = startExternally,
            )

            return Effective(
                ActiveExternalEventStream(
                    vertex = vertex,
                ),
                subscription.toEffectHandle(),
            )
        }
    }
}

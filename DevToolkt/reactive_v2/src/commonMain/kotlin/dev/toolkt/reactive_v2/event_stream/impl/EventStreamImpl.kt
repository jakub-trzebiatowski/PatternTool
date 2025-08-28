package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v2.Transaction

internal abstract class EventStreamImpl<EventT> {
    internal class ManagedSubscription<ValueT>(
        initialOrigin: EventStreamImpl<ValueT>,
        override val subscriber: Subscriber<ValueT>,
    ) : Subscription<ValueT> {
        companion object {
            fun <ValueT> setup(
                context: Transaction.RewiringContext,
                initialOrigin: EventStreamImpl<ValueT>,
                subscriber: Subscriber<ValueT>,
            ): ManagedSubscription<ValueT> {
                val managedSubscription = ManagedSubscription(
                    initialOrigin = initialOrigin,
                    subscriber = subscriber,
                )

                initialOrigin.addSubscription(
                    context = context,
                    subscription = managedSubscription,
                )

                return managedSubscription
            }
        }

        private var _linkedOrigin = initialOrigin

        fun relink(
            newOrigin: EventStreamImpl<ValueT>,
        ) {
            _linkedOrigin = newOrigin
        }

        override val linkedOrigin: EventStreamImpl<ValueT>
            get() = _linkedOrigin

        override fun subscribe(
            context: Transaction.RewiringContext,
        ) {
            linkedOrigin.addSubscription(
                context = context,
                subscription = this,
            )
        }

        override fun unsubscribe(
            context: Transaction.RewiringContext,
        ): EventStreamImpl<ValueT> {
            val finalOrigin = linkedOrigin

            finalOrigin.removeSubscription(
                context = context,
                subscription = this,
            )

            return finalOrigin
        }
    }

    private val subscriptions: PlatformNativeSet<ManagedSubscription<EventT>> by lazy {
        platformNativeSetOf()
    }

    internal fun bindSubscriber(
        subscriber: Subscriber<EventT>,
    ): ManagedSubscription<EventT> = ManagedSubscription(
        initialOrigin = this,
        subscriber = subscriber,
    )

    internal fun subscribe(
        rewiringContext: Transaction.RewiringContext,
        subscriber: Subscriber<EventT>,
    ): Subscription<EventT> = ManagedSubscription.setup(
        context = rewiringContext,
        initialOrigin = this,
        subscriber = subscriber,
    )

    private fun addSubscription(
        context: Transaction.RewiringContext,
        subscription: ManagedSubscription<EventT>,
    ) {
        val wasAdded = subscriptions.add(subscription)

        if (!wasAdded) {
            throw IllegalStateException("Subscription is already added")
        }

        if (subscriptions.size == 1) {
            onFirstSubscriberAdded(
                rewiringContext = context,
            )
        }
    }

    private fun removeSubscription(
        context: Transaction.RewiringContext,
        subscription: ManagedSubscription<EventT>,
    ) {
        val wasRemoved = subscriptions.remove(subscription)

        if (!wasRemoved) {
            throw IllegalStateException("Unrecognized subscription")
        }

        if (subscriptions.size == 0) {
            onLastSubscriberRemoved(
                rewiringContext = context,
            )
        }
    }

    protected fun notifySubscribers(
        propagationContext: Transaction.PropagationContext,
        event: EventT,
    ) {
        subscriptions.forEach { subscription ->
            subscription.subscriber.handleEvent(
                propagationContext = propagationContext,
                event = event,
            )
        }
    }

    abstract fun onFirstSubscriberAdded(
        rewiringContext: Transaction.RewiringContext,
    )

    abstract fun onLastSubscriberRemoved(
        rewiringContext: Transaction.RewiringContext,
    )
}

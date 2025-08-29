package dev.toolkt.reactive_v2.event_stream.impl

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf
import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.event_stream.impl.EventStreamImpl.ManagedSubscription

internal abstract class EventStreamImpl<EventT> {
    internal class ManagedSubscription<ValueT>(
        initialOrigin: EventStreamImpl<ValueT>,
        override val subscriber: Subscriber<ValueT>,
    ) : Subscription<ValueT> {
        private var _linkedOrigin = initialOrigin

        fun relink(
            newOrigin: EventStreamImpl<ValueT>,
        ) {
            _linkedOrigin = newOrigin
        }

        override val linkedOrigin: EventStreamImpl<ValueT>
            get() = _linkedOrigin

        override fun subscribe(
            rewiringContext: Transaction.RewiringContext,
        ) {
            linkedOrigin.addSubscription(
                context = rewiringContext,
                subscription = this,
            )
        }

        override fun unsubscribe(
            rewiringContext: Transaction.RewiringContext,
        ): EventStreamImpl<ValueT> {
            val finalOrigin = linkedOrigin

            finalOrigin.removeSubscription(
                context = rewiringContext,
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

    internal fun addSubscription(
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

    internal fun removeSubscription(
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

internal fun <EventT> EventStreamImpl<EventT>.subscribe(
    rewiringContext: Transaction.RewiringContext,
    subscriber: Subscriber<EventT>,
): Subscription<EventT> {
    val managedSubscription = ManagedSubscription(
        initialOrigin = this,
        subscriber = subscriber,
    )

    this.addSubscription(
        context = rewiringContext,
        subscription = managedSubscription,
    )

    return managedSubscription
}

package dev.toolkt.reactive_v2.event_stream

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf

internal abstract class EventStreamImpl<EventT> {
    internal class ManagedSubscription<ValueT> private constructor(
        initialOrigin: EventStreamImpl<ValueT>,
        override val subscriber: Subscriber<ValueT>,
    ) : Subscription<ValueT> {
        companion object {
            fun <ValueT> setup(
                initialOrigin: EventStreamImpl<ValueT>,
                subscriber: Subscriber<ValueT>,
            ): ManagedSubscription<ValueT> {
                val managedSubscription = ManagedSubscription(
                    initialOrigin = initialOrigin,
                    subscriber = subscriber,
                )

                initialOrigin.addSubscription(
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

        override fun unsubscribe(): EventStreamImpl<ValueT> {
            val finalOrigin = linkedOrigin

            finalOrigin.removeSubscription(
                subscription = this,
            )

            return finalOrigin
        }
    }

    private val subscriptions: PlatformNativeSet<ManagedSubscription<EventT>> by lazy {
        platformNativeSetOf()
    }

    internal fun subscribe(
        subscriber: Subscriber<EventT>,
    ): Subscription<EventT> = ManagedSubscription.setup(
        initialOrigin = this,
        subscriber = subscriber,
    )

    private fun addSubscription(
        subscription: ManagedSubscription<EventT>,
    ) {
        val wasAdded = subscriptions.add(subscription)

        if (!wasAdded) {
            throw IllegalStateException("Subscription is already added")
        }

        if (subscriptions.size == 1) {
            onFirstSubscriberAdded()
        }
    }

    private fun removeSubscription(
        subscription: ManagedSubscription<EventT>,
    ) {
        val wasRemoved = subscriptions.remove(subscription)

        if (!wasRemoved) {
            throw IllegalStateException("Unrecognized subscription")
        }

        if (subscriptions.size == 0) {
            onLastSubscriberRemoved()
        }
    }

    protected fun notifySubscribers(
        event: EventT,
    ) {
        subscriptions.forEach { subscription ->
            subscription.subscriber.handleEvent(
                event = event,
            )
        }
    }

    abstract fun onFirstSubscriberAdded()

    abstract fun onLastSubscriberRemoved()
}

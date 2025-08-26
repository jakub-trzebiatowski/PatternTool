package dev.toolkt.reacitve_ng.event_stream_ng

import dev.toolkt.core.platform.PlatformNativeSet
import dev.toolkt.core.platform.platformNativeSetOf

abstract class EventStreamImpl<EventT> {
    private val listeners: PlatformNativeSet<LinkedListener<EventT>> by lazy {
        platformNativeSetOf()
    }

    internal abstract fun subscribe(
        listener: LinkedListener<EventT>,
    ): SubscriptionLink<EventT>

    /*

    internal fun subscribe(
        listener: LinkedListener<EventT>,
    ): SubscriptionLink<EventT> {
        listener.link(source = this)

        listeners.add(listener)

        return object : SubscriptionLink<EventT> {
            override fun unsubscribe(): EventStreamImpl<EventT> {
                // The source could've changed if the listener was relinked in the meantime!
                val source = listener.unlink()

                source.listeners.remove(listener)

                return source
            }
        }
    }*/

    protected fun publishEvent(
        event: EventT,
    ) {
        TODO()
    }

    // TODO: Figure this out
    open fun onResumed() {}

    open fun onPaused() {}
}

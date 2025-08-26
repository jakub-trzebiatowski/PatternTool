package dev.toolkt.reacitve_ng.event_stream_ng

internal abstract class LinkedListener<EventT> {
    private var linkedSource: EventStreamImpl<EventT>? = null

    fun link(
        source: EventStreamImpl<EventT>,
    ) {
        if (linkedSource != null) {
            throw IllegalStateException("Listener is already linked to a source")
        }

        linkedSource = source
    }

    fun unlink(): EventStreamImpl<EventT> {
        val linkedSource = this.linkedSource ?: throw IllegalStateException("Listener is not linked to a source")

        this.linkedSource = null

        return linkedSource
    }

    abstract fun handle(
        event: EventT,
    )
}

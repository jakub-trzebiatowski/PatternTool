package dev.toolkt.reacitve_ng.event_stream_ng

internal abstract class LinkedObserver<ValueT> {
    private var linkedSource: CellImpl<ValueT>? = null

    fun link(
        source: CellImpl<ValueT>,
    ) {
        if (linkedSource != null) {
            throw IllegalStateException("Listener is already linked to a source")
        }

        linkedSource = source
    }

    fun unlink(): CellImpl<ValueT> {
        val linkedSource = this.linkedSource ?: throw IllegalStateException("Listener is not linked to a source")

        this.linkedSource = null

        return linkedSource
    }

    abstract fun handleUpdate(
        newValue: ValueT,
    )
}

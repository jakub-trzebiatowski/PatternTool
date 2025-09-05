package dev.toolkt.reactive_v3.event_stream.vertices

internal abstract class StatelessEventStreamVertex<EventT> : AudibleEventStreamVertexBase<EventT>() {
    enum class Mode {
        Paused, Resumed,
    }

    final override fun ensureFresh(): EventStreamVertex<EventT> = when (currentMode) {
        Mode.Paused -> refresh()
        Mode.Resumed -> this
    }

    override fun onFirstListenerAdded() {
        resume()
    }

    override fun onLastListenerRemoved() {
        pause()
    }

    private val currentMode: Mode
        get() = when {
            listenerCount == 0 -> Mode.Paused
            else -> Mode.Resumed
        }

    protected abstract fun refresh(): EventStreamVertex<EventT>

    protected abstract fun resume()

    protected abstract fun pause()
}

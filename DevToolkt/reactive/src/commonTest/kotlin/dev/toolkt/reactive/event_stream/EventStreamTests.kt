package dev.toolkt.reactive.event_stream

import dev.toolkt.reactive.Listener
import dev.toolkt.reactive.UnconditionalListener
import dev.toolkt.reactive.Transaction
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertIs

/**
 * Tests of the fundamental [EventStream] operations
 */
class EventStreamTests {
    @Test
    fun testListen() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        // Create a dependent stream to make the system non-trivial
        val dependentStream = eventEmitter.map { it.toString() }

        val buffer = mutableListOf<String>()

        fun add(element: String) {
            buffer.add(element)
        }

        val subscription = dependentStream.listenExternally(::add)

        assertEquals(
            expected = emptyList(),
            actual = buffer,
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = listOf("1"),
            actual = buffer,
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = listOf("1", "2"),
            actual = buffer,
        )

        subscription.cancel()

        eventEmitter.emitExternally(3)

        assertEquals(
            expected = listOf("1", "2"),
            actual = buffer,
        )
    }

    @Test
    fun testListenTwice() {
        val listener = object : UnconditionalListener<Any>() {
            override fun handleUnconditionally(
                transaction: Transaction,
                event: Any,
            ) {
            }
        }

        val eventEmitter = EventEmitter.createExternally<Int>()

        // Create a dependent stream to make the system non-trivial
        val dependentStream = eventEmitter.map { it.toString() }

        dependentStream.listen(listener)

        assertIs<IllegalStateException>(
            assertFails {
                dependentStream.listen(listener)
            },
        )
    }

    private class Buffer {
        val list = mutableListOf<String>()
    }

    @Test
    fun testListenWeak() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        // Create a dependent stream to make the system non-trivial
        val dependentStream = eventEmitter.map { it.toString() }

        val buffer = Buffer()

        fun add(
            buffer: Buffer,
            element: String,
        ) {
            buffer.list.add(element)
        }

        val subscription = dependentStream.listenWeak(
            target = buffer, listener = ::add
        )

        assertEquals(
            expected = emptyList(),
            actual = buffer.list,
        )

        eventEmitter.emitExternally(1)

        assertEquals(
            expected = listOf("1"),
            actual = buffer.list,
        )

        eventEmitter.emitExternally(2)

        assertEquals(
            expected = listOf("1", "2"),
            actual = buffer.list,
        )

        subscription.cancel()

        eventEmitter.emitExternally(3)

        assertEquals(
            expected = listOf("1", "2"),
            actual = buffer.list,
        )
    }

    @Test
    fun testListenWeak_sameListener_sameTarget() {
        val weakListener = object : TargetingListener<Any, Any> {
            override fun handle(
                transaction: Transaction,
                target: Any,
                event: Any,
            ): Listener.Conclusion = Listener.Conclusion.KeepListening
        }

        val eventEmitter = EventEmitter.createExternally<Int>()

        val target = object {}

        // Create a dependent stream to make the system non-trivial
        val dependentStream = eventEmitter.map { it.toString() }

        dependentStream.listenWeak(
            target = target,
            listener = weakListener,
        )

        dependentStream.listenWeak(
            target = target,
            listener = weakListener,
        )
    }

    @Test
    fun testListenWeak_differentListeners_sameTarget() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val target = object {}

        // Create a dependent stream to make the system non-trivial
        val dependentStream = eventEmitter.map { it.toString() }

        @Suppress("unused")
        fun handle1(target: Any, element: String) {
        }

        @Suppress("unused")
        fun handle2(target: Any, element: String) {
        }

        dependentStream.listenWeak(
            target = target,
            listener = ::handle1,
        )

        dependentStream.listenWeak(
            target = target,
            listener = ::handle2,
        )
    }

    @Test
    fun testListenWeak_sameListener_differentTargets() {
        val eventEmitter = EventEmitter.createExternally<Int>()

        val target1 = object {}

        val target2 = object {}

        // Create a dependent stream to make the system non-trivial
        val dependentStream = eventEmitter.map { it.toString() }

        @Suppress("unused")
        fun handle(target: Any, element: String) {
        }

        dependentStream.listenWeak(
            target = target1,
            listener = ::handle,
        )

        dependentStream.listenWeak(
            target = target2,
            listener = ::handle,
        )
    }
}

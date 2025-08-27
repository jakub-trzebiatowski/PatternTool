package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.RewiringOperation

internal interface Pin {
    @RewiringOperation
    fun unpin()
}

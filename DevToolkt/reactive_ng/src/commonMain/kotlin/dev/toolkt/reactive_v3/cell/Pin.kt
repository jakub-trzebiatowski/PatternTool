package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.RewiringOperation
import dev.toolkt.reactive_v3.Transaction

internal interface Pin {
    @RewiringOperation
    fun unpin(
        rewiringContext: Transaction.RewiringContext,
    )
}

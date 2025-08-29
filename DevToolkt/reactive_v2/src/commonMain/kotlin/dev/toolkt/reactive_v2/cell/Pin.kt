package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.RewiringOperation
import dev.toolkt.reactive_v2.Transaction

internal interface Pin {
    @RewiringOperation
    fun unpin(
        rewiringContext: Transaction.RewiringContext,
    )
}

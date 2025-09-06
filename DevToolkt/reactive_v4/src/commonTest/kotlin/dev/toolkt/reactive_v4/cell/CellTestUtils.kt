package dev.toolkt.reactive_v4.cell

import dev.toolkt.reactive_v4.Transaction
import dev.toolkt.reactive_v4.cell.sample

fun <ValueT> Cell<ValueT>.sampleExternally(): ValueT = Transaction.execute {
    this@sampleExternally.sample()
}

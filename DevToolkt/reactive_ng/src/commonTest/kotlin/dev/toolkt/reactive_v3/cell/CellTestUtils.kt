package dev.toolkt.reactive_v3.cell

import dev.toolkt.reactive_v3.Transaction
import dev.toolkt.reactive_v3.cell.sample

fun <ValueT> Cell<ValueT>.sampleExternally(): ValueT = Transaction.execute {
    this@sampleExternally.sample()
}

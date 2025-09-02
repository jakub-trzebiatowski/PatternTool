package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.Transaction
import dev.toolkt.reactive_v2.cell.sample

fun <ValueT> Cell<ValueT>.sampleExternally(): ValueT = Transaction.execute {
    this@sampleExternally.sample()
}

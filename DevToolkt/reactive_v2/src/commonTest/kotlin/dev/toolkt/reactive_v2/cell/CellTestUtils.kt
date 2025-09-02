package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.Transaction

fun <ValueT> ProperCell<ValueT>.sampleExternally(): ValueT = Transaction.execute {
    this@sampleExternally.sample()
}

package dev.toolkt.reactive.test_utils

import dev.toolkt.reactive.Subscription
import dev.toolkt.reactive.cell.Cell
import dev.toolkt.reactive.cell.sampleExternally

class CellVerifier<ValueT> private constructor(
    private val cell: Cell<ValueT>,
    private val newValuesVerifier: EventStreamVerifier<ValueT>,
) {
    companion object {
        fun <ValueT> listen(
            cell: Cell<ValueT>,
        ): Pair<CellVerifier<ValueT>, Subscription> {
            val (newValuesVerifier, subscription) = EventStreamVerifier.listen(
                eventStream = cell.newValues,
            )

            return Pair(
                CellVerifier(
                    cell = cell,
                    newValuesVerifier = newValuesVerifier,
                ),
                subscription,
            )
        }

        fun <ValueT> listenForever(
            cell: Cell<ValueT>,
        ): CellVerifier<ValueT> = listen(
            cell = cell,
        ).first
    }

    fun getCurrentValue(): ValueT = cell.sampleExternally()

    fun removeReceivedNewValues(): List<ValueT> = newValuesVerifier.removeReceivedEvents()
}

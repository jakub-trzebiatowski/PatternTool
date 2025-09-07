package dev.toolkt.reactive_v4.cell.vertices

import dev.toolkt.reactive_v4.Transaction

internal class Map3DynamicCellVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
    initialSourceCellVertex1: CellVertex<ValueT1>,
    initialSourceCellVertex2: CellVertex<ValueT2>,
    initialSourceCellVertex3: CellVertex<ValueT3>,
    private val transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
) : StatelessCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT1, ValueT2, ValueT3, TransformedValueT> fresh(
            freshSourceCellVertex1: CellVertex<ValueT1>,
            freshSourceCellVertex2: CellVertex<ValueT2>,
            freshSourceCellVertex3: CellVertex<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
        ): CellVertex<TransformedValueT> {

            if (freshSourceCellVertex1 is InertCellVertex<ValueT1> && freshSourceCellVertex2 is InertCellVertex<ValueT2> && freshSourceCellVertex3 is InertCellVertex<ValueT3>) {
                return Map3InertCellVertex(
                    sourceCellVertex1 = freshSourceCellVertex1,
                    sourceCellVertex2 = freshSourceCellVertex2,
                    sourceCellVertex3 = freshSourceCellVertex3,
                    transform = transform,
                )
            }

            return Map3DynamicCellVertex(
                initialSourceCellVertex1 = freshSourceCellVertex1,
                initialSourceCellVertex2 = freshSourceCellVertex2,
                initialSourceCellVertex3 = freshSourceCellVertex3,
                transform = transform,
            )
        }
    }

    init {
        require(
            initialSourceCellVertex1 is DynamicCellVertex<ValueT1> || initialSourceCellVertex2 is DynamicCellVertex<ValueT2> || initialSourceCellVertex3 is DynamicCellVertex<ValueT3>
        ) {
            "At least one of the initial source cells must be dynamic."
        }
    }

    private var sourceCellVertex1: CellVertex<ValueT1> = initialSourceCellVertex1

    private var sourceCellVertex2: CellVertex<ValueT2> = initialSourceCellVertex2

    private var sourceCellVertex3: CellVertex<ValueT3> = initialSourceCellVertex3

    override fun refresh(
        probingContext: Transaction.ProbingContext,
    ): CellVertex<TransformedValueT> {
        val freshSourceCellVertex1 = sourceCellVertex1.ensureFresh(
            probingContext = probingContext,
        )

        val freshSourceCellVertex2 = sourceCellVertex2.ensureFresh(
            probingContext = probingContext,
        )

        val freshSourceCellVertex3 = sourceCellVertex3.ensureFresh(
            probingContext = probingContext,
        )

        if (freshSourceCellVertex1 is InertCellVertex<ValueT1> && freshSourceCellVertex2 is InertCellVertex<ValueT2> && freshSourceCellVertex3 is InertCellVertex<ValueT3>) {
            dispose()

            return Map3InertCellVertex(
                sourceCellVertex1 = freshSourceCellVertex1,
                sourceCellVertex2 = freshSourceCellVertex2,
                sourceCellVertex3 = freshSourceCellVertex3,
                transform = transform,
            )
        }

        sourceCellVertex1 = freshSourceCellVertex1
        sourceCellVertex2 = freshSourceCellVertex2
        sourceCellVertex3 = freshSourceCellVertex3

        return this
    }

    override fun activate(rewiringContext: Transaction.RewiringContext) {
        TODO("Not yet implemented")
    }

    override fun deactivate(rewiringContext: Transaction.RewiringContext) {
        TODO("Not yet implemented")
    }

    override fun computeStableValue(
        probingContext: Transaction.ProbingContext,
    ): TransformedValueT = transform(
        sourceCellVertex1.retrieveStableValue(
            probingContext = probingContext,
        ),
        sourceCellVertex2.retrieveStableValue(
            probingContext = probingContext,
        ),
        sourceCellVertex3.retrieveStableValue(
            probingContext = probingContext,
        ),
    )

    override fun computeUpdatedValue(
        propagationContext: Transaction.PropagationContext,
    ): UpdatedValue<TransformedValueT>? {
        TODO("Not yet implemented")
    }

    override fun process(
        propagationContext: Transaction.PropagationContext,
    ) {
        TODO("Not yet implemented")
    }

    override fun computeUpdate(
        propagationContext: Transaction.PropagationContext,
    ): Update<TransformedValueT> {
        TODO("Not yet implemented")
    }
}

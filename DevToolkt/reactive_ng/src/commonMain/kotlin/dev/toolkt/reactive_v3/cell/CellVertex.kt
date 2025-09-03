package dev.toolkt.reactive_v3.cell

sealed class CellVertex<ValueT> {

    abstract fun ensureFresh(): CellVertex<ValueT>


    abstract fun getValue(): ValueT
}

abstract class FrozenCellVertex<ValueT> : CellVertex<ValueT>() {
    final override fun getValue(): ValueT = getFrozenValue()

    override fun ensureFresh(): CellVertex<ValueT> = this

    abstract fun getFrozenValue(): ValueT
}

abstract class LiveCellVertex<ValueT> : CellVertex<ValueT>() {

    override fun ensureFresh(): CellVertex<ValueT> {
        TODO("Not yet implemented")
    }

    final override fun getValue(): ValueT = getLiveValue()

    abstract fun getLiveValue(): ValueT

    abstract fun refresh(): CellVertex<ValueT>
}

class Map2LiveCellVertex<ValueT1, ValueT2, TransformedValueT>(
    private var sourceCell1: LiveCellVertex<ValueT1>,
    private var sourceCell2: LiveCellVertex<ValueT2>,
    private val transform: (ValueT1, ValueT2) -> TransformedValueT,
) : LiveCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT1, ValueT2, TransformedValueT> fresh(
            sourceCell1: CellVertex<ValueT1>,
            sourceCell2: CellVertex<ValueT2>,
            transform: (ValueT1, ValueT2) -> TransformedValueT,
        ): LiveCellVertex<TransformedValueT> {

            val foo = sourceCell1.ensureFresh() as? LiveCellVertex<ValueT1> ?: return TODO()

            return TODO()
        }
    }

    override fun refresh(): CellVertex<TransformedValueT> {

        val freshSourceCell1 = sourceCell1.refresh()

        TODO()

    }

    override fun getLiveValue(): TransformedValueT {
        TODO("Not yet implemented")
    }

}

class Map3LiveCellVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
    private var sourceCell1: LiveCellVertex<ValueT1>,
    private var sourceCell2: LiveCellVertex<ValueT2>,
    private var sourceCell3: LiveCellVertex<ValueT3>,
    private val transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
) : LiveCellVertex<TransformedValueT>() {
    companion object {
        fun <ValueT1, ValueT2, ValueT3, TransformedValueT> fresh(
            sourceCell1: CellVertex<ValueT1>,
            sourceCell2: CellVertex<ValueT2>,
            sourceCell3: CellVertex<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
        ): CellVertex<TransformedValueT> {
            val refreshingResult = refreshed(
                sourceCell1 = sourceCell1,
                sourceCell2 = sourceCell2,
                sourceCell3 = sourceCell3,
                transform = transform,
            )

            return when (refreshingResult) {
                is ReducedFreshVertex<ValueT1, ValueT2, ValueT3, TransformedValueT> -> refreshingResult.reducedVertex

                is RefreshedDeps<ValueT1, ValueT2, ValueT3, TransformedValueT> -> Map3LiveCellVertex(
                    sourceCell1 = refreshingResult.sourceCell1,
                    sourceCell2 = refreshingResult.sourceCell2,
                    sourceCell3 = refreshingResult.sourceCell3,
                    transform = transform,
                )
            }
        }

        sealed interface RefreshingResult<ValueT1, ValueT2, ValueT3, TransformedValueT>

        data class ReducedFreshVertex<ValueT1, ValueT2, ValueT3, TransformedValueT>(
            val reducedVertex: LiveCellVertex<TransformedValueT>,
        ) : RefreshingResult<ValueT1, ValueT2, ValueT3, TransformedValueT>

        data class RefreshedDeps<ValueT1, ValueT2, ValueT3, TransformedValueT>(
            val sourceCell1: LiveCellVertex<ValueT1>,
            val sourceCell2: LiveCellVertex<ValueT2>,
            val sourceCell3: LiveCellVertex<ValueT3>,
        ) : RefreshingResult<ValueT1, ValueT2, ValueT3, TransformedValueT>

        fun <ValueT1, ValueT2, ValueT3, TransformedValueT> refreshed(
            sourceCell1: CellVertex<ValueT1>,
            sourceCell2: CellVertex<ValueT2>,
            sourceCell3: CellVertex<ValueT3>,
            transform: (ValueT1, ValueT2, ValueT3) -> TransformedValueT,
        ): RefreshingResult<ValueT1, ValueT2, ValueT3, TransformedValueT> {
            val refreshedSourceCell1 = when (val refreshedSourceCell1 = sourceCell1.ensureFresh()) {
                is FrozenCellVertex<ValueT1> -> {
                    return ReducedFreshVertex(
                        reducedVertex = Map2LiveCellVertex.fresh(
                            sourceCell1 = sourceCell2,
                            sourceCell2 = sourceCell3,
                        ) { value2, value3 ->
                            transform(
                                refreshedSourceCell1.getFrozenValue(),
                                value2,
                                value3,
                            )
                        },
                    )
                }

                is LiveCellVertex<ValueT1> -> refreshedSourceCell1
            }

            val refreshedSourceCell2 = when (val refreshedSourceCell2 = sourceCell2.ensureFresh()) {
                is FrozenCellVertex<ValueT2> -> {
                    return ReducedFreshVertex(
                        reducedVertex = Map2LiveCellVertex.fresh(
                            sourceCell1 = refreshedSourceCell1,
                            sourceCell2 = sourceCell3,
                        ) { value1, value3 ->
                            transform(
                                value1,
                                refreshedSourceCell2.getFrozenValue(),
                                value3,
                            )
                        },
                    )
                }

                is LiveCellVertex<ValueT2> -> refreshedSourceCell2
            }

            val refreshedSourceCell3 = when (val refreshedSourceCell3 = sourceCell3.ensureFresh()) {
                is FrozenCellVertex<ValueT3> -> {
                    return ReducedFreshVertex(
                        reducedVertex = Map2LiveCellVertex.fresh(
                            sourceCell1 = refreshedSourceCell1,
                            sourceCell2 = refreshedSourceCell2,
                        ) { value1, value2 ->
                            transform(
                                value1,
                                value2,
                                refreshedSourceCell3.getFrozenValue(),
                            )
                        },
                    )
                }

                is LiveCellVertex<ValueT3> -> refreshedSourceCell3
            }

            return RefreshedDeps(
                sourceCell1 = refreshedSourceCell1,
                sourceCell2 = refreshedSourceCell2,
                sourceCell3 = refreshedSourceCell3,
            )
        }
    }

    override fun refresh(): CellVertex<TransformedValueT> {
        val refreshingResult = refreshed(
            sourceCell1 = sourceCell1,
            sourceCell2 = sourceCell2,
            sourceCell3 = sourceCell3,
            transform = transform,
        )

        when (refreshingResult) {
            is ReducedFreshVertex<ValueT1, ValueT2, ValueT3, TransformedValueT> -> return refreshingResult.reducedVertex

            is RefreshedDeps<ValueT1, ValueT2, ValueT3, TransformedValueT> -> {
                sourceCell1 = refreshingResult.sourceCell1
                sourceCell2 = refreshingResult.sourceCell2
                sourceCell3 = refreshingResult.sourceCell3

                return this
            }
        }
    }

    override fun getLiveValue(): TransformedValueT = transform(
        sourceCell1.getValue(),
        sourceCell2.getValue(),
        sourceCell3.getValue(),
    )
}


data class EvaluatedCellVertex<ValueT>(
    val evaluatedValue: ValueT,
) : FrozenCellVertex<ValueT>() {
    override fun getFrozenValue(): ValueT = evaluatedValue
}

abstract class ComputedCellVertex<ValueT> : FrozenCellVertex<ValueT>() {
    override fun getFrozenValue(): ValueT {
        TODO("Not yet implemented")
    }
}

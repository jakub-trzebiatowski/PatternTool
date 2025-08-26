package dev.toolkt.reacitve_ng.event_stream_ng

internal class MapCellImpl<ValueT> private constructor(
    source: CellImpl<ValueT>,
) : StatelessCellImpl<
        ValueT,
        MapCellImpl.MapInertMode<ValueT>,
        MapCellImpl.MapActiveMode<ValueT>,
        >(
    initialMode = MapInertMode(
        source = source,
    ),
) {
    interface MapMode<ValueT> : Mode {
        val currentSource: CellImpl<ValueT>
    }

    data class MapInertMode<ValueT>(
        val source: CellImpl<ValueT>,
    ) : MapMode<ValueT>, InertMode {
        override val currentSource: CellImpl<ValueT>
            get() = source
    }

    class MapActiveMode<ValueT>(
        val sourceObservationLink: ObservationLink<ValueT>,
    ) : MapMode<ValueT>, ActiveMode {
        override val currentSource: CellImpl<ValueT>
            get() = sourceObservationLink.currentSource
    }

    override val newValues: EventStreamImpl<ValueT>
        get() = TODO()

    override fun enterInertMode(
        previousState: MapActiveMode<ValueT>,
    ): MapInertMode<ValueT> {
        val sourceCell = previousState.sourceObservationLink.unobserve()

        return MapInertMode(
            source = sourceCell,
        )
    }

    override fun enterActiveMode(
        previousState: MapInertMode<ValueT>,
    ): MapActiveMode<ValueT> {
        val sourceHandle = previousState.source.observe(
            observer = object : LinkedObserver<ValueT>() {
                override fun handleUpdate(newValue: ValueT) {
                    TODO("Not yet implemented")
                }
            },
        )

        return MapActiveMode(
            sourceObservationLink = sourceHandle,
        )
    }
}

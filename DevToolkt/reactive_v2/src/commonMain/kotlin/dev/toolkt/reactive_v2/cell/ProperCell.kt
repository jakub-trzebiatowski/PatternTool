package dev.toolkt.reactive_v2.cell

import dev.toolkt.reactive_v2.cell.impl.CellImpl
import kotlin.jvm.JvmInline

@JvmInline
internal value class ProperCell<ValueT> internal constructor(
    internal val impl: CellImpl<ValueT>,
): Cell<ValueT>

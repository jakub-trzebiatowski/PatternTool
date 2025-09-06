package dev.toolkt.reactive_v4

/**
 * An external variable that can be integrated with the reactive system.
 */
interface ExternalVariable<ValueT> {
    /**
     * Read the current value of the external variable. Reading the value shouldn't cause
     * the external system to change its behavior in an observable way, implying
     * that this can be called multiple times within a single transaction and
     * return the same value each time.
     */
    @ExternalOperation
    fun read(): ValueT
}

context(momentContext: MomentContext) fun <ValueT> ExternalVariable<ValueT>.sample(): ValueT {
    // Read the variable's value assuming that it sticks to the contract
    return read()
}

package dev.toolkt.reactive_v3.test_utils

import dev.toolkt.core.platform.PlatformWeakReference
import dev.toolkt.core.platform.test_utils.awaitCollection
import dev.toolkt.reactive_v3.Entity

suspend fun <EntityT : Entity> PlatformWeakReference<EntityT>.awaitEntityCollection() {
    val entity = get() ?: return
    return this.awaitCollection(tag = entity.name)
}

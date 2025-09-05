package dev.toolkt.reactive_v3

import dev.toolkt.core.platform.PlatformWeakMap

abstract class Entity {
    companion object {
        private var nextId = 0

        val entityById = PlatformWeakMap<Int, Entity>()

        fun getEntityById(
            id: Int,
        ): Entity? = entityById[id]
    }

    val id: Int = ++nextId

    val name: String
        get() {
            val userTagString = userTag?.let { "[$it]" } ?: ""
            return "${this::class.simpleName}$userTagString#$id"
        }

    private var userTag: String? = null

    fun setUserTag(userTag: String) {
        this.userTag = userTag
    }

    init {
//        entityById.add(
//            key = id,
//            value = this,
//        )
    }
}

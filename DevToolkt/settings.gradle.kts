pluginManagement {
    repositories {
        gradlePluginPortal()
    }
}

plugins {
    // Apply the foojay-resolver plugin to allow automatic download of JDKs
    id("org.gradle.toolchains.foojay-resolver-convention") version "0.9.0"
}

rootProject.name = "DevToolkt"

include(
    "core",
    "coreSystemTests",
    "coreTestUtils",
    "domApiCompatExtra",
    "geometry",
    "geometryTestUtils",
    "jsApiCompat",
    "math",
    "pureDom",
    "reactive",
    "reactive_v2",
    "reactive_v3",
    "reactive_v4",
    "reactiveDom",
    "reactiveDomExtra",
    "reactiveSystemTests",
    "reactiveTestUtils",
    "threeJsCompat",
)

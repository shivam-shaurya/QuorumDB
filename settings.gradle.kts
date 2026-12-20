rootProject.name = "quorumdb"

// Modules exist only once they hold code. The web console (web/) is built with npm, not Gradle.
include("kv", "storage", "standalone", "raft-core", "contracts", "node", "client", "gateway", "benchmarks")

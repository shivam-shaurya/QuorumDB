// End-to-end load and failover benchmarks against real node processes (M6). Not part of the default test run.
plugins { application }

dependencies {
    implementation(project(":client"))
    implementation(project(":node")) // launched as separate JVMs from this classpath, never in-process
    implementation(libs.gson)
    implementation(libs.grpc.netty.shaded)
}

application {
    mainClass.set("io.quorumdb.bench.Bench")
    applicationName = "quorumdb-bench"
}

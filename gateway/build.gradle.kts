// REST gateway, telemetry aggregation and constrained experiment runner (M5, ADR 0014). Not a consensus authority.
plugins { application }

dependencies {
    implementation(project(":client"))
    implementation(libs.gson)
    implementation(libs.grpc.netty.shaded)
    testImplementation(project(":node")) // the gate test launches real supervised node processes
}

application {
    mainClass.set("io.quorumdb.gateway.Main")
    applicationName = "quorumdb-gateway"
}

tasks.withType<Test>().configureEach { maxParallelForks = 1 }

plugins { application }

dependencies {
    implementation(project(":raft-core"))
    implementation(project(":contracts"))
    implementation(libs.grpc.netty.shaded)
    testImplementation(project(":client"))
}

application {
    mainClass.set("io.quorumdb.node.Main")
    applicationName = "quorumdb-node"
}

// Cluster tests start real node JVMs from the test classpath.
tasks.withType<Test>().configureEach { maxParallelForks = 1 }

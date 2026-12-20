plugins {
    `java-library`
    application
}

dependencies {
    api(project(":contracts"))
    implementation(libs.grpc.netty.shaded)
}

application {
    mainClass.set("io.quorumdb.client.Cli")
    applicationName = "quorumdb"
}

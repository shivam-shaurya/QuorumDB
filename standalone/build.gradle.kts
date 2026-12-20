plugins { application }

dependencies {
    implementation(project(":kv"))
    implementation(project(":storage"))
}

application {
    mainClass.set("io.quorumdb.standalone.Cli")
    applicationName = "quorumdb-standalone"
}

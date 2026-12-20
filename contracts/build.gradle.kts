// Protobuf/gRPC contracts plus the canonical KV <-> proto mapping shared by node and client.
plugins {
    `java-library`
    alias(libs.plugins.protobuf)
}

dependencies {
    api(project(":kv"))
    api(libs.grpc.protobuf)
    api(libs.grpc.stub)
    api(libs.protobuf.java)
    compileOnly(libs.annotations.api)
}

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:${libs.versions.protobuf.get()}" }
    plugins { create("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:${libs.versions.grpc.get()}" } }
    generateProtoTasks { all().forEach { it.plugins { create("grpc") } } }
}

// Generated sources are not ours to lint.
tasks.withType<JavaCompile>().configureEach { options.compilerArgs.removeAll(listOf("-Werror")) }

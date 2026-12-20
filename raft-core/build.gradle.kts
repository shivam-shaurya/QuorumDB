// Pure, deterministic Raft: no threads, no wall-clock time, no networking (ADR 0007).
plugins { `java-library` }

dependencies {
    api(project(":storage")) // LogEntry is part of the message API
}

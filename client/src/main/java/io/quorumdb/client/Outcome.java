package io.quorumdb.client;

import io.quorumdb.kv.Result;

/** What the client knows about one logical request after all retries. */
public sealed interface Outcome {
    /** Definitively committed and applied; result is the (possibly deduplicated) original result. */
    record Committed(Result result, long logIndex, String node) implements Outcome {}

    /** May or may not have taken effect. Retrying with the same request id is safe and resolves it. */
    record Unknown(String reason) implements Outcome {}

    /** Definitively not executed: rejected as invalid, or no attempt was ever accepted into a log. */
    record Failed(String reason) implements Outcome {}
}

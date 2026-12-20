package io.quorumdb.kv;

import java.util.Arrays;
import java.util.OptionalLong;

/** Definitive outcome of applying a committed command. Every variant here is a committed result. */
public sealed interface Result {

    /** PUT applied, or CAS matched and applied. version == log index of this command. */
    record Written(long version) implements Result {}

    /** GET found the key. */
    record Found(byte[] value, long version) implements Result {
        @Override public byte[] value() { return value.clone(); }
        @Override public boolean equals(Object o) {
            return o instanceof Found f && f.version == version && Arrays.equals(f.value, value);
        }
        @Override public int hashCode() { return 31 * Long.hashCode(version) + Arrays.hashCode(value); }
        @Override public String toString() { return "Found[version=" + version + ", bytes=" + value.length + "]"; }
    }

    /** GET or DELETE on a missing key. */
    record Absent() implements Result {}

    /** DELETE removed the key; previousVersion is the version it had. */
    record Deleted(long previousVersion) implements Result {}

    /** CAS committed but did not apply. currentVersion is empty if the key was absent. */
    record CasMismatch(OptionalLong currentVersion) implements Result {}

    /** Same RequestId was already used with a different payload. Nothing changed. */
    record RequestConflict() implements Result {}

    /** A deterministic capacity limit prevented the command. Nothing changed. */
    record Rejected(Reason reason) implements Result {
        public enum Reason { KEY_LIMIT, DEDUP_LIMIT }
    }

    record NoopApplied() implements Result {}

    /** One-line human-readable form used by both CLIs. Values are shown as UTF-8. */
    static String format(Result r) {
        return switch (r) {
            case Written w -> "WRITTEN version=" + w.version();
            case Found f -> "FOUND version=" + f.version() + " value=" + new String(f.value(), java.nio.charset.StandardCharsets.UTF_8);
            case Absent a -> "ABSENT";
            case Deleted d -> "DELETED previousVersion=" + d.previousVersion();
            case CasMismatch m -> "CAS_MISMATCH current=" + (m.currentVersion().isPresent() ? m.currentVersion().getAsLong() : "absent");
            case RequestConflict c -> "REQUEST_CONFLICT (request id reused with a different payload)";
            case Rejected rj -> "REJECTED " + rj.reason();
            case NoopApplied n -> "NOOP";
        };
    }
}

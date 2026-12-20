package io.quorumdb.storage;

import java.io.IOException;

/**
 * Durable data is inconsistent in a way that is NOT explainable as an interrupted append. The node
 * must not start: discarding the data could lose committed entries. Operator intervention required.
 */
public final class CorruptLogException extends IOException {
    private static final long serialVersionUID = 1L;

    public CorruptLogException(String message) { super(message); }
}

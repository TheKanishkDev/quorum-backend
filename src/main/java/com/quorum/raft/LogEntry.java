package com.quorum.raft;

/** One replicated command in the Raft log, e.g. balance = 5000. */
public record LogEntry(int term, String key, String value) {
    public String display() {
        return key + " = " + value;
    }
}

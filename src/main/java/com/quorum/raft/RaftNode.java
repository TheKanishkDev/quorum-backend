package com.quorum.raft;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * One Raft node. Holds its own state (role, term, votedFor, log,
 * commitIndex, key-value store), as a Raft peer would.
 * Framework-free by design, so it can be hosted by Spring Boot unchanged.
 */
public class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    public final int id;
    public final String name;

    // --- persistent state (would be on disk in production) ---
    public int currentTerm = 0;
    public Integer votedFor = null;
    public final List<LogEntry> log = new ArrayList<>();

    // --- volatile state ---
    public Role role = Role.FOLLOWER;
    public int commitIndex = -1;      // highest log index known committed
    public int lastApplied = -1;      // highest log index applied to kv
    public Integer leaderId = null;
    public final Map<String, String> kv = new LinkedHashMap<>();

    // --- fault-injection controls ---
    public boolean down = false;
    public int partitionGroup = 0;    // 0 or 1 when network is partitioned

    // --- timers ---
    long electionDeadlineMs;
    long lastHeartbeatSentMs = 0;

    public RaftNode(int id, String name) {
        this.id = id;
        this.name = name;
        resetElectionTimer();
    }

    /**
     * Randomized election timeout (1500-3000 ms). This randomness is what
     * breaks split votes: if every node votes for itself, the node whose
     * timer expires first in the next round requests votes before the
     * others time out, so a majority can form instead of repeating.
     */
    public void resetElectionTimer() {
        electionDeadlineMs = System.currentTimeMillis()
                + ThreadLocalRandom.current().nextLong(1500, 3000);
    }

    public int lastLogIndex() {
        return log.size() - 1;
    }

    public int lastLogTerm() {
        return log.isEmpty() ? 0 : log.get(log.size() - 1).term();
    }

    /** Raft rule: candidate log is up-to-date if its last term is higher,
     *  or same term and at least as long. */
    boolean logIsUpToDate(int candidateLastTerm, int candidateLastIndex) {
        if (candidateLastTerm != lastLogTerm()) {
            return candidateLastTerm > lastLogTerm();
        }
        return candidateLastIndex >= lastLogIndex();
    }

    void becomeFollower(int term) {
        currentTerm = Math.max(currentTerm, term);
        role = Role.FOLLOWER;
        resetElectionTimer();
    }

    /** Apply newly committed entries to the key-value store, in order. */
    void applyCommitted() {
        while (lastApplied < commitIndex && lastApplied + 1 < log.size()) {
            lastApplied++;
            LogEntry e = log.get(lastApplied);
            kv.put(e.key(), e.value());
        }
    }
}

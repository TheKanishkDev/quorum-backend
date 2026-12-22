package com.quorum.raft;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Base64;

/**
 * Disk persistence for one Raft node's durable state: currentTerm,
 * votedFor, the log, and commitIndex. This mirrors production Raft,
 * where these fields must reach stable storage before a node replies
 * to RPCs, so a crash/restart cannot make a node vote twice in one
 * term or forget a committed entry.
 *
 * Format is a small line-based text file per node (node-{id}.state),
 * written atomically (temp file + rename) so a crash mid-write never
 * leaves a half-written state file behind. Keys/values are Base64 so
 * arbitrary user strings survive the round trip.
 */
final class NodeStore {

    private final Path file;

    NodeStore(Path dataDir, int nodeId) {
        this.file = dataDir.resolve("node-" + nodeId + ".state");
    }

    /** Serialized form of the node's durable state (also used for change detection). */
    static String serialize(RaftNode n) {
        StringBuilder sb = new StringBuilder();
        sb.append("term=").append(n.currentTerm).append('\n');
        sb.append("votedFor=").append(n.votedFor == null ? -1 : n.votedFor).append('\n');
        sb.append("commitIndex=").append(n.commitIndex).append('\n');
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        for (LogEntry e : n.log) {
            sb.append("entry=").append(e.term()).append(' ')
                    .append(enc.encodeToString(e.key().getBytes(StandardCharsets.UTF_8)))
                    .append(' ')
                    .append(enc.encodeToString(e.value().getBytes(StandardCharsets.UTF_8)))
                    .append('\n');
        }
        return sb.toString();
    }

    void save(String serialized) {
        try {
            Files.createDirectories(file.getParent());
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            Files.writeString(tmp, serialized, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE, StandardOpenOption.SYNC);
            try {
                Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Could not persist Raft node state to " + file, e);
        }
    }

    /** Load durable state into the node. Returns false if no state file exists yet. */
    boolean loadInto(RaftNode n) {
        if (!Files.exists(file)) return false;
        try {
            Base64.Decoder dec = Base64.getUrlDecoder();
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (line.startsWith("term=")) {
                    n.currentTerm = Integer.parseInt(line.substring(5).trim());
                } else if (line.startsWith("votedFor=")) {
                    int v = Integer.parseInt(line.substring(9).trim());
                    n.votedFor = v < 0 ? null : v;
                } else if (line.startsWith("commitIndex=")) {
                    n.commitIndex = Integer.parseInt(line.substring(12).trim());
                } else if (line.startsWith("entry=")) {
                    String[] parts = line.substring(6).trim().split(" ");
                    int term = Integer.parseInt(parts[0]);
                    String key = new String(dec.decode(parts[1]), StandardCharsets.UTF_8);
                    String value = new String(dec.decode(parts[2]), StandardCharsets.UTF_8);
                    n.log.add(new LogEntry(term, key, value));
                }
            }
            // Rebuild the key-value store from committed entries, exactly
            // like a real Raft peer replaying its log after a restart.
            n.commitIndex = Math.min(n.commitIndex, n.log.size() - 1);
            n.lastApplied = -1;
            n.applyCommitted();
            n.role = RaftNode.Role.FOLLOWER;
            n.leaderId = null;
            n.resetElectionTimer();
            return true;
        } catch (IOException e) {
            throw new UncheckedIOException("Could not load Raft node state from " + file, e);
        }
    }

    void delete() {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not delete Raft node state " + file, e);
        }
    }
}

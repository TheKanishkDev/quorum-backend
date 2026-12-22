package com.quorum.raft;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * A 5-node Raft cluster.
 *
 * Nodes exchange real RequestVote / AppendEntries messages (method calls
 * here, HTTP between containers in the Docker setup). Every Raft safety
 * rule is enforced: one vote per term, log up-to-date check, majority
 * (3 of 5) required to elect a leader and to commit an entry, log
 * consistency check with conflict truncation, commit propagation.
 *
 * Scope note: in this deployment the 5 nodes run as objects in a single
 * JVM process, so node failure and network partition are simulated flags.
 * The consensus logic itself is fully implemented, not scripted. Each node's durable
 * Raft state (term, votedFor, log, commitIndex) is persisted to its own
 * file under the configured data directory, so committed data and votes
 * survive a backend restart. docker-compose.yml documents the
 * separate-container deployment path.
 */
public class RaftCluster {

    public static final int NODE_COUNT = 5;
    public static final int MAJORITY = NODE_COUNT / 2 + 1; // 3
    private static final long HEARTBEAT_MS = 400;

    public final List<RaftNode> nodes = new ArrayList<>();
    public boolean partitioned = false;

    /** Human-readable event log describing cluster activity for the UI. */
    public final Deque<Map<String, Object>> events = new ArrayDeque<>();
    /** Recent RPC messages, so the frontend can animate packet flow. */
    public final Deque<Map<String, Object>> messages = new ArrayDeque<>();
    private long eventSeq = 0;
    private long messageSeq = 0;

    private Thread ticker;
    private volatile boolean running = false;

    /** Per-node disk stores; null when running purely in memory (tests). */
    private final List<NodeStore> stores = new ArrayList<>();
    private final String[] lastPersisted = new String[NODE_COUNT];
    public final boolean persistent;

    /** Change listeners (SSE streaming to the frontend). */
    private final List<Consumer<String>> listeners = new CopyOnWriteArrayList<>();

    /** In-memory cluster (used by unit tests that do not test persistence). */
    public RaftCluster() {
        this(null);
    }

    /**
     * Cluster with per-node disk persistence under {@code dataDir}
     * (null = in memory only). Existing node state files are loaded, so
     * committed entries, terms and votes survive a backend restart.
     */
    public RaftCluster(Path dataDir) {
        this.persistent = dataDir != null;
        String[] names = {"Node A", "Node B", "Node C", "Node D", "Node E"};
        int restored = 0;
        for (int i = 0; i < NODE_COUNT; i++) {
            RaftNode node = new RaftNode(i, names[i]);
            if (persistent) {
                NodeStore store = new NodeStore(dataDir, i);
                stores.add(store);
                if (store.loadInto(node)) restored++;
                lastPersisted[i] = NodeStore.serialize(node);
            }
            nodes.add(node);
        }
        if (restored > 0) {
            event("Cluster restarted: restored persisted state for " + restored + "/5 nodes from disk (log, current term, vote, and commit index). A new leader election will begin.");
        } else {
            event("Cluster started: 5 nodes are electing a leader. A candidate requires a majority of 3/5 votes to become leader.");
        }
    }

    /** Register a listener notified ("event" / "message") on cluster changes. */
    public void addChangeListener(Consumer<String> listener) {
        listeners.add(listener);
    }

    private void notifyChange(String kind) {
        for (Consumer<String> listener : listeners) {
            try {
                listener.accept(kind);
            } catch (RuntimeException ignored) {
                // A broken stream consumer must never break consensus.
            }
        }
    }

    /** Persist any node whose durable state changed since the last save. */
    private void persistChanged() {
        if (!persistent) return;
        for (int i = 0; i < NODE_COUNT; i++) {
            String serialized = NodeStore.serialize(nodes.get(i));
            if (!serialized.equals(lastPersisted[i])) {
                stores.get(i).save(serialized);
                lastPersisted[i] = serialized;
            }
        }
    }

    // ------------------------------------------------------------------
    // lifecycle
    // ------------------------------------------------------------------
    public synchronized void start() {
        if (running) return;
        running = true;
        ticker = new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(50);
                    synchronized (RaftCluster.this) {
                        tick();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "raft-ticker");
        ticker.setDaemon(true);
        ticker.start();
    }

    public synchronized void stop() {
        running = false;
        if (ticker != null) ticker.interrupt();
        persistChanged();
    }

    public synchronized void reset() {
        partitioned = false;
        events.clear();
        messages.clear();
        for (int i = 0; i < NODE_COUNT; i++) {
            RaftNode fresh = new RaftNode(i, nodes.get(i).name);
            nodes.set(i, fresh);
            if (persistent) {
                stores.get(i).delete();
                lastPersisted[i] = NodeStore.serialize(fresh);
                stores.get(i).save(lastPersisted[i]);
            }
        }
        event("Cluster reset: all node state cleared, including persisted state. A new leader election is in progress.");
    }

    // ------------------------------------------------------------------
    // network model
    // ------------------------------------------------------------------
    boolean reachable(RaftNode a, RaftNode b) {
        if (a.down || b.down) return false;
        return !partitioned || a.partitionGroup == b.partitionGroup;
    }

    int reachableCount(RaftNode from) {
        int n = 0;
        for (RaftNode m : nodes) if (reachable(from, m)) n++;
        return n;
    }

    // ------------------------------------------------------------------
    // core Raft tick: election timeouts + heartbeats
    // ------------------------------------------------------------------
    private void tick() {
        long now = System.currentTimeMillis();
        for (RaftNode n : nodes) {
            if (n.down) continue;
            if (n.role == RaftNode.Role.LEADER) {
                if (now - n.lastHeartbeatSentMs >= HEARTBEAT_MS) {
                    n.lastHeartbeatSentMs = now;
                    broadcastAppendEntries(n);
                }
            } else if (now >= n.electionDeadlineMs) {
                startElection(n);
            }
        }
        persistChanged();
    }

    private void startElection(RaftNode candidate) {
        candidate.currentTerm++;
        candidate.role = RaftNode.Role.CANDIDATE;
        candidate.votedFor = candidate.id;
        candidate.leaderId = null;
        candidate.resetElectionTimer();
        int votes = 1; // self-vote
        List<String> voters = new ArrayList<>();
        voters.add(candidate.name + " (self-vote)");

        for (RaftNode peer : nodes) {
            if (peer == candidate || !reachable(candidate, peer)) continue;
            message(candidate.id, peer.id, "RequestVote");
            if (handleRequestVote(peer, candidate)) {
                votes++;
                voters.add(peer.name);
                message(peer.id, candidate.id, "VoteGranted");
            }
        }

        if (votes >= MAJORITY) {
            candidate.role = RaftNode.Role.LEADER;
            candidate.leaderId = candidate.id;
            candidate.lastHeartbeatSentMs = 0;
            event(candidate.name + " elected leader for term " + candidate.currentTerm
                    + " with " + votes + "/5 votes (majority: " + MAJORITY
                    + "). Votes received from: " + String.join(", ", voters) + ".");
            broadcastAppendEntries(candidate);
        } else {
            candidate.role = RaftNode.Role.FOLLOWER;
            event(candidate.name + " did not win the election for term "
                    + candidate.currentTerm + ": received " + votes
                    + "/5 votes, short of the majority of " + MAJORITY
                    + ". Votes received from: " + String.join(", ", voters)
                    + ". Randomized election timeouts will stagger the next election"
                    + " and prevent repeated split votes.");
        }
    }

    /** Raft RequestVote RPC handler on the receiving node. */
    private boolean handleRequestVote(RaftNode voter, RaftNode candidate) {
        if (candidate.currentTerm < voter.currentTerm) return false;
        if (candidate.currentTerm > voter.currentTerm) {
            voter.becomeFollower(candidate.currentTerm);
            voter.votedFor = null;
        }
        boolean canVote = voter.votedFor == null || voter.votedFor == candidate.id;
        boolean logOk = voter.logIsUpToDate(candidate.lastLogTerm(), candidate.lastLogIndex());
        if (canVote && logOk) {
            voter.votedFor = candidate.id;
            voter.resetElectionTimer();
            return true;
        }
        return false;
    }

    /** Leader sends AppendEntries (heartbeat + any missing entries + commit index). */
    private void broadcastAppendEntries(RaftNode leader) {
        for (RaftNode peer : nodes) {
            if (peer == leader || !reachable(leader, peer)) continue;
            message(leader.id, peer.id, "AppendEntries");
            handleAppendEntries(peer, leader);
        }
        advanceLeaderCommit(leader);
    }

    /** Raft AppendEntries RPC handler on the receiving node. */
    private boolean handleAppendEntries(RaftNode follower, RaftNode leader) {
        if (leader.currentTerm < follower.currentTerm) return false;
        // A legitimate leader exists for this term: step down to follower.
        follower.becomeFollower(leader.currentTerm);
        follower.leaderId = leader.id;
        follower.resetElectionTimer();

        // Log consistency: truncate entries that conflict with leader's log,
        // then copy every entry the follower is missing.
        int common = 0;
        while (common < follower.log.size() && common < leader.log.size()
                && follower.log.get(common).term() == leader.log.get(common).term()
                && follower.log.get(common).display().equals(leader.log.get(common).display())) {
            common++;
        }
        if (follower.log.size() > common) {
            // Never truncate committed entries (Raft safety); only uncommitted tail.
            int keep = Math.max(common, follower.commitIndex + 1);
            while (follower.log.size() > keep) {
                follower.log.remove(follower.log.size() - 1);
            }
            if (follower.lastApplied >= follower.log.size()) {
                follower.lastApplied = follower.log.size() - 1;
            }
        }
        for (int i = follower.log.size(); i < leader.log.size(); i++) {
            follower.log.add(leader.log.get(i));
        }
        // Commit propagation: follower commits up to leader's commit index.
        int newCommit = Math.min(leader.commitIndex, follower.log.size() - 1);
        if (newCommit > follower.commitIndex) {
            follower.commitIndex = newCommit;
            follower.applyCommitted();
        }
        return true;
    }

    /** Leader commits an entry once a majority of nodes hold it. */
    private void advanceLeaderCommit(RaftNode leader) {
        for (int idx = leader.log.size() - 1; idx > leader.commitIndex; idx--) {
            if (leader.log.get(idx).term() != leader.currentTerm) continue;
            int holders = 0;
            for (RaftNode m : nodes) {
                if (reachable(leader, m) && m.log.size() > idx
                        && m.log.get(idx).display().equals(leader.log.get(idx).display())) {
                    holders++;
                }
            }
            if (holders >= MAJORITY) {
                leader.commitIndex = idx;
                leader.applyCommitted();
                // Tell followers immediately so their commit index catches up.
                for (RaftNode peer : nodes) {
                    if (peer != leader && reachable(leader, peer)) {
                        handleAppendEntries(peer, leader);
                    }
                }
                break;
            }
        }
    }

    // ------------------------------------------------------------------
    // client write
    // ------------------------------------------------------------------
    public synchronized Map<String, Object> write(String key, String value, Integer viaNodeId) {
        if (key == null || key.isBlank() || key.length() > 64) {
            throw new IllegalArgumentException("Key must not be blank and must not exceed 64 characters.");
        }
        if (value == null || value.isBlank() || value.length() > 256) {
            throw new IllegalArgumentException("Value must not be blank and must not exceed 256 characters.");
        }
        if (viaNodeId != null && (viaNodeId < 0 || viaNodeId >= NODE_COUNT)) {
            throw new IllegalArgumentException("Via node id must be between 0 and " + (NODE_COUNT - 1) + ".");
        }
        Map<String, Object> result = new LinkedHashMap<>();
        RaftNode leader;
        if (viaNodeId != null) {
            RaftNode via = nodes.get(viaNodeId);
            if (via.down) {
                return reject(result, "Write rejected: " + via.name + " is down and cannot accept writes.");
            }
            if (via.role != RaftNode.Role.LEADER) {
                return reject(result, "Write rejected: " + via.name
                        + " is not the leader (current role: " + via.role
                        + "). Writes are accepted only by the leader"
                        + (via.leaderId != null
                                ? " (current leader: " + nodes.get(via.leaderId).name + ")."
                                : "."));
            }
            leader = via;
        } else {
            leader = currentLeader();
            if (leader == null) {
                return reject(result, "Write rejected: no leader is currently available. "
                        + "An election may be in progress, or too few nodes are reachable "
                        + "to form a majority. Writes require a leader.");
            }
        }

        int reach = reachableCount(leader);
        if (reach < MAJORITY) {
            event("Write rejected: leader " + leader.name + " can reach only " + reach
                    + "/5 nodes, short of the majority of " + MAJORITY
                    + " required to commit. No entry was appended.");
            return reject(result, "Write rejected: leader " + leader.name
                    + " is in the minority partition and cannot reach a majority"
                    + " (reachable: " + reach + "/5 nodes; majority: " + MAJORITY
                    + "). The write was not committed.");
        }

        LogEntry entry = new LogEntry(leader.currentTerm, key, value);
        leader.log.add(entry);
        event("Write received by leader " + leader.name + ": " + entry.display()
                + ". Entry appended to the leader log; replication to followers is in progress.");
        broadcastAppendEntries(leader);

        int holders = 0;
        for (RaftNode m : nodes) {
            if (reachable(leader, m) && m.log.contains(entry)) holders++;
        }
        boolean committed = leader.commitIndex >= leader.log.size() - 1;
        if (committed) {
            event("Entry committed: " + entry.display() + " is replicated on " + holders
                    + "/5 nodes (majority: " + MAJORITY
                    + ") and will survive a leader failure.");
        }
        result.put("ok", committed);
        result.put("committed", committed);
        result.put("leader", leader.name);
        result.put("copies", holders);
        result.put("message", committed
                ? entry.display() + " committed successfully (" + holders
                        + "/5 nodes hold the entry)."
                : "Entry appended to the leader log but not yet committed; "
                        + "a majority acknowledgement is still required.");
        persistChanged();
        return result;
    }

    private Map<String, Object> reject(Map<String, Object> result, String reason) {
        result.put("ok", false);
        result.put("committed", false);
        result.put("message", reason);
        return result;
    }

    /** The leader with the highest term among reachable, alive nodes. */
    public synchronized RaftNode currentLeader() {
        RaftNode best = null;
        for (RaftNode n : nodes) {
            if (!n.down && n.role == RaftNode.Role.LEADER) {
                if (best == null || n.currentTerm > best.currentTerm) best = n;
            }
        }
        return best;
    }

    // ------------------------------------------------------------------
    // fault-injection controls
    // ------------------------------------------------------------------
    public synchronized Map<String, Object> toggleNode(int id) {
        if (id < 0 || id >= NODE_COUNT) {
            throw new IllegalArgumentException("Node id must be between 0 and " + (NODE_COUNT - 1) + ".");
        }
        RaftNode n = nodes.get(id);
        n.down = !n.down;
        if (n.down) {
            boolean wasLeader = n.role == RaftNode.Role.LEADER;
            n.role = RaftNode.Role.FOLLOWER;
            n.leaderId = null;
            event(n.name + " is down." + (wasLeader
                    ? " The leader has failed; heartbeats have stopped and the remaining"
                            + " nodes will elect a new leader. Committed entries remain"
                            + " available on the surviving nodes."
                    : " The remaining nodes will continue operating."));
        } else {
            n.role = RaftNode.Role.FOLLOWER;
            n.leaderId = null;
            n.resetElectionTimer();
            event(n.name + " has rejoined the cluster as a follower. The leader will replicate any missing log entries and advance its commit index (catch-up).");
            RaftNode leader = currentLeader();
            if (leader != null && reachable(leader, n)) {
                handleAppendEntries(n, leader);
            }
        }
        persistChanged();
        return Map.of("ok", true, "node", n.name, "down", n.down);
    }

    public synchronized Map<String, Object> killLeader() {
        RaftNode leader = currentLeader();
        if (leader == null) {
            return Map.of("ok", false, "message", "No leader is currently available to terminate.");
        }
        return toggleNode(leader.id);
    }

    public synchronized Map<String, Object> setPartition(boolean enabled) {
        partitioned = enabled;
        if (enabled) {
            nodes.get(0).partitionGroup = 0;
            nodes.get(1).partitionGroup = 0;
            nodes.get(2).partitionGroup = 1;
            nodes.get(3).partitionGroup = 1;
            nodes.get(4).partitionGroup = 1;
            event("Network partition created: [Node A, Node B] | [Node C, Node D, Node E]. "
                    + "The minority partition (2 nodes) cannot elect a leader or commit writes"
                    + " because a majority of " + MAJORITY + " is required; the majority"
                    + " partition (3 nodes) remains available. This prevents divergent"
                    + " committed state.");
        } else {
            event("Network partition healed: all 5 nodes are reachable again. The leader will replicate the latest log entries so that all nodes converge.");
            RaftNode leader = currentLeader();
            if (leader != null) broadcastAppendEntries(leader);
        }
        for (RaftNode n : nodes) n.resetElectionTimer();
        persistChanged();
        return Map.of("ok", true, "partitioned", partitioned);
    }

    // ------------------------------------------------------------------
    // events / messages / state snapshot for the API
    // ------------------------------------------------------------------
    private void event(String text) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("id", ++eventSeq);
        e.put("time", System.currentTimeMillis());
        e.put("text", text);
        events.addFirst(e);
        while (events.size() > 60) events.removeLast();
        notifyChange("event");
    }

    private void message(int from, int to, String type) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", ++messageSeq);
        m.put("from", from);
        m.put("to", to);
        m.put("type", type);
        m.put("time", System.currentTimeMillis());
        messages.addLast(m);
        while (messages.size() > 60) messages.removeFirst();
        notifyChange("message");
    }

    public synchronized Map<String, Object> state() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("partitioned", partitioned);
        s.put("majority", MAJORITY);
        s.put("persistent", persistent);
        s.put("serverTime", System.currentTimeMillis());
        RaftNode leader = currentLeader();
        s.put("leaderId", leader == null ? null : leader.id);
        List<Map<String, Object>> ns = new ArrayList<>();
        for (RaftNode n : nodes) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", n.id);
            m.put("name", n.name);
            m.put("role", n.down ? "DOWN" : n.role.name());
            m.put("term", n.currentTerm);
            m.put("down", n.down);
            m.put("group", partitioned ? n.partitionGroup : 0);
            m.put("commitIndex", n.commitIndex);
            m.put("lastApplied", n.lastApplied);
            m.put("logLength", n.log.size());
            m.put("votedFor", n.votedFor);
            List<Map<String, Object>> entries = new ArrayList<>();
            for (int i = 0; i < n.log.size(); i++) {
                LogEntry e = n.log.get(i);
                Map<String, Object> em = new LinkedHashMap<>();
                em.put("index", i);
                em.put("term", e.term());
                em.put("key", e.key());
                em.put("value", e.value());
                em.put("committed", i <= n.commitIndex);
                entries.add(em);
            }
            m.put("log", entries);
            m.put("kv", new LinkedHashMap<>(n.kv));
            ns.add(m);
        }
        s.put("nodes", ns);
        s.put("events", new ArrayList<>(events));
        s.put("messages", new ArrayList<>(messages));
        return s;
    }
}

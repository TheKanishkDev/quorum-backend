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
 * Honest scope note: in this hosted/lab build the 5 nodes run as objects
 * in ONE JVM process, so "kill" and "partition" are simulated flags.
 * The consensus logic itself is real, not scripted. Each node's durable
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

    /** Human-readable Hinglish event log for the UI. */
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
            event("Backend restart ke baad " + restored + "/5 servers ne apna saved data disk se wapas load kiya — committed entries, term aur vote sab safe hain. Ab naya leader chuna jayega.");
        } else {
            event("System chalu hua — 5 servers leader chun rahe hain. Jise 3 ya zyada vote milenge, wahi leader banega.");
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
        event("Reset ho gaya sir — saara data saaf (disk par bhi), 5 servers phir se leader chun rahe hain.");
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
        voters.add(candidate.name + " (khud ko)");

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
            event("👑 " + candidate.name + " LEADER ban gaya (term " + candidate.currentTerm
                    + ") — " + votes + "/5 vote mile: " + String.join(", ", voters)
                    + ". Majority 3 chahiye thi, mil gayi.");
            broadcastAppendEntries(candidate);
        } else {
            candidate.role = RaftNode.Role.FOLLOWER;
            event(candidate.name + " leader banne gaya par sirf " + votes
                    + "/5 vote mile — majority (3) nahi bani, isliye leader nahi bana. "
                    + "Random timer ki wajah se agla election koi aur pehle shuru karega, loop nahi chalega.");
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
        // A legitimate leader exists for this term: step down and obey.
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
            throw new IllegalArgumentException("Key khali nahi ho sakti aur 64 characters se lambi nahi ho sakti.");
        }
        if (value == null || value.isBlank() || value.length() > 256) {
            throw new IllegalArgumentException("Value khali nahi ho sakti aur 256 characters se lambi nahi ho sakti.");
        }
        if (viaNodeId != null && (viaNodeId < 0 || viaNodeId >= NODE_COUNT)) {
            throw new IllegalArgumentException("Via node 0 se " + (NODE_COUNT - 1) + " ke beech hona chahiye.");
        }
        Map<String, Object> result = new LinkedHashMap<>();
        RaftNode leader;
        if (viaNodeId != null) {
            RaftNode via = nodes.get(viaNodeId);
            if (via.down) {
                return reject(result, via.name + " band hai sir, usse write nahi ho sakta.");
            }
            if (via.role != RaftNode.Role.LEADER) {
                return reject(result, via.name + " leader nahi hai (" + via.role
                        + " hai). Write sirf leader leta hai"
                        + (via.leaderId != null ? " — leader hai " + nodes.get(via.leaderId).name + "." : "."));
            }
            leader = via;
        } else {
            leader = currentLeader();
            if (leader == null) {
                return reject(result, "Abhi koi leader nahi hai sir — election chal raha hai ya majority servers band hain. "
                        + "Leader ke bina write nahi hota, yehi safety hai.");
            }
        }

        int reach = reachableCount(leader);
        if (reach < MAJORITY) {
            event("⛔ Write reject: leader " + leader.name + " ke paas sirf " + reach
                    + "/5 servers hain. Majority (3) ke bina data pakka save nahi ho sakta, "
                    + "isliye system ne galat copy banane se mana kar diya.");
            return reject(result, "Leader " + leader.name + " minority mein hai — sirf " + reach
                    + "/5 servers uske saath hain, majority 3 chahiye. Write reject, data safe raha.");
        }

        LogEntry entry = new LogEntry(leader.currentTerm, key, value);
        leader.log.add(entry);
        event("✍️ User ne leader " + leader.name + " ko diya: " + entry.display()
                + ". Leader ne apne log mein likha, ab copies bhej raha hai…");
        broadcastAppendEntries(leader);

        int holders = 0;
        for (RaftNode m : nodes) {
            if (reachable(leader, m) && m.log.contains(entry)) holders++;
        }
        boolean committed = leader.commitIndex >= leader.log.size() - 1;
        if (committed) {
            event("✅ " + entry.display() + " commit ho gaya — " + holders
                    + "/5 servers par copy hai, majority mil gayi. Ab leader band bhi ho jaye to data nahi khoyega.");
        }
        result.put("ok", committed);
        result.put("committed", committed);
        result.put("leader", leader.name);
        result.put("copies", holders);
        result.put("message", committed
                ? entry.display() + " pakka save ho gaya (" + holders + "/5 copies)."
                : "Entry leader ke paas hai par abhi commit nahi hua.");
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
    // chaos controls
    // ------------------------------------------------------------------
    public synchronized Map<String, Object> toggleNode(int id) {
        if (id < 0 || id >= NODE_COUNT) {
            throw new IllegalArgumentException("Node id 0 se " + (NODE_COUNT - 1) + " ke beech hona chahiye.");
        }
        RaftNode n = nodes.get(id);
        n.down = !n.down;
        if (n.down) {
            boolean wasLeader = n.role == RaftNode.Role.LEADER;
            n.role = RaftNode.Role.FOLLOWER;
            n.leaderId = null;
            event("💀 " + n.name + " band ho gaya." + (wasLeader
                    ? " Leader gaya! Heartbeat ruk gaya, baaki servers naya leader chunenge — data unke paas safe hai."
                    : " Baaki servers kaam jaari rakhenge."));
        } else {
            n.role = RaftNode.Role.FOLLOWER;
            n.leaderId = null;
            n.resetElectionTimer();
            event("🟢 " + n.name + " wapas chalu hua. Leader use latest data copy bhej kar barabar kar dega (catch-up).");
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
            return Map.of("ok", false, "message", "Abhi koi leader hi nahi hai sir.");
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
            event("✂️ Network kat gaya: [Node A, Node B] ek taraf, [Node C, Node D, Node E] doosri taraf. "
                    + "Chhota group (2) leader nahi bana sakta kyunki majority 3 chahiye — "
                    + "isliye do alag galat data kabhi nahi banega. Bada group kaam karta rahega.");
        } else {
            event("🔗 Network jud gaya — sab servers phir ek saath hain. Leader sabko latest copy bhej kar barabar kar dega.");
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

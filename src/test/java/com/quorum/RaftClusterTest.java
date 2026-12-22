package com.quorum;

import com.quorum.raft.RaftCluster;
import com.quorum.raft.RaftNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Behavioural tests for the Raft core. These run the real cluster
 * (real timers, real elections), so each test waits for convergence
 * with a generous timeout instead of sleeping a fixed amount.
 */
class RaftClusterTest {

    private RaftCluster cluster;

    @BeforeEach
    void setUp() {
        cluster = new RaftCluster();
        cluster.start();
    }

    @AfterEach
    void tearDown() {
        cluster.stop();
    }

    private void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 12_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Timed out waiting for: " + what);
    }

    private RaftNode awaitLeader() throws InterruptedException {
        await("a leader to be elected", () -> cluster.currentLeader() != null);
        return cluster.currentLeader();
    }

    @Test
    void electsExactlyOneLeaderWithMajority() throws Exception {
        RaftNode leader = awaitLeader();
        assertNotNull(leader);
        long leaders = cluster.nodes.stream()
                .filter(n -> !n.down && n.role == RaftNode.Role.LEADER)
                .count();
        assertEquals(1, leaders, "exactly one leader must exist");
    }

    @Test
    void splitVotesResolveThroughRandomizedTimeouts() throws Exception {
        // Repeatedly reset: even when nodes self-vote and split the first
        // round, randomized election timers must produce a leader quickly.
        for (int round = 0; round < 3; round++) {
            cluster.reset();
            RaftNode leader = awaitLeader();
            assertNotNull(leader, "round " + round + " must elect a leader");
        }
    }

    @Test
    void writeCommitsOnlyAfterMajorityAck() throws Exception {
        awaitLeader();
        Map<String, Object> result = cluster.write("balance", "5000", null);
        assertEquals(Boolean.TRUE, result.get("ok"));
        assertEquals(Boolean.TRUE, result.get("committed"));
        int copies = (Integer) result.get("copies");
        assertTrue(copies >= RaftCluster.MAJORITY, "commit requires majority copies, got " + copies);

        await("all alive nodes to hold the committed entry", () ->
                cluster.nodes.stream().filter(n -> !n.down)
                        .allMatch(n -> "5000".equals(n.kv.get("balance"))));
    }

    @Test
    void killingLeaderElectsNewLeaderAndDataSurvives() throws Exception {
        RaftNode first = awaitLeader();
        cluster.write("balance", "5000", null);
        cluster.killLeader();

        RaftNode second = awaitLeader();
        assertTrue(second.id != first.id, "a different node must take over");
        Map<String, Object> result = cluster.write("balance", "7500", null);
        assertEquals(Boolean.TRUE, result.get("committed"));

        await("survivors to converge on new value", () ->
                cluster.nodes.stream().filter(n -> !n.down)
                        .allMatch(n -> "7500".equals(n.kv.get("balance"))));
    }

    @Test
    void minorityPartitionCannotCommitButMajorityCan() throws Exception {
        RaftNode leader = awaitLeader();
        cluster.write("balance", "5000", null);
        cluster.setPartition(true);

        // Majority side (C, D, E) must elect a leader and keep writing.
        await("majority side to have a leader", () ->
                cluster.nodes.stream().anyMatch(n -> !n.down
                        && n.partitionGroup == 1
                        && n.role == RaftNode.Role.LEADER));

        Map<String, Object> majorityWrite = cluster.write("balance", "9000", null);
        assertEquals(Boolean.TRUE, majorityWrite.get("committed"),
                "majority side must keep committing during partition");

        // Minority side (A, B): no node there may commit a write.
        for (int id : new int[]{0, 1}) {
            Map<String, Object> r = cluster.write("balance", "1", id);
            assertEquals(Boolean.FALSE, r.get("committed"),
                    "minority node " + id + " must not commit");
        }
        // The minority must never hold the majority's committed value yet,
        // and must never have applied its own rejected value.
        for (int id : new int[]{0, 1}) {
            assertFalse("1".equals(cluster.nodes.get(id).kv.get("balance")),
                    "rejected minority write must never be applied");
        }
    }

    @Test
    void logsConvergeIdenticalAfterHeal() throws Exception {
        awaitLeader();
        cluster.write("balance", "5000", null);
        cluster.setPartition(true);
        await("majority leader during partition", () ->
                cluster.nodes.stream().anyMatch(n -> !n.down
                        && n.partitionGroup == 1
                        && n.role == RaftNode.Role.LEADER));
        cluster.write("city", "Ghaziabad", null);
        cluster.write("balance", "9000", null);

        cluster.setPartition(false);
        await("all logs identical after heal", () -> {
            var reference = cluster.nodes.get(2).log;
            return cluster.nodes.stream().allMatch(n ->
                    n.log.size() == reference.size()
                            && "9000".equals(n.kv.get("balance"))
                            && "Ghaziabad".equals(n.kv.get("city")));
        });
    }

    @Test
    void writeRejectedWhenNoLeader() throws Exception {
        awaitLeader();
        // Kill 3 of 5: remaining 2 can never form a majority.
        cluster.toggleNode(0);
        cluster.toggleNode(1);
        cluster.toggleNode(2);
        Thread.sleep(600);
        Map<String, Object> result = cluster.write("balance", "5000", null);
        assertEquals(Boolean.FALSE, result.get("committed"));
        assertTrue(String.valueOf(result.get("message")).contains("leader")
                || String.valueOf(result.get("message")).contains("majority")
                || String.valueOf(result.get("message")).contains("minority"));
    }

    @Test
    void writeViaFollowerIsRejectedWithLeaderHint() throws Exception {
        RaftNode leader = awaitLeader();
        RaftNode follower = cluster.nodes.stream()
                .filter(n -> !n.down && n.id != leader.id)
                .findFirst().orElseThrow();
        Map<String, Object> result = cluster.write("balance", "5000", follower.id);
        assertEquals(Boolean.FALSE, result.get("committed"));
        assertTrue(String.valueOf(result.get("message")).contains("is not the leader"),
                "rejection must explain only the leader takes writes");
        assertTrue(follower.log.isEmpty(), "rejected via-follower write must not append anywhere");
    }

    @Test
    void invalidWritesAreRejected() throws Exception {
        awaitLeader();
        assertThrows(IllegalArgumentException.class, () -> cluster.write("", "5000", null));
        assertThrows(IllegalArgumentException.class, () -> cluster.write("balance", " ", null));
        assertThrows(IllegalArgumentException.class,
                () -> cluster.write("k".repeat(65), "5000", null));
        assertThrows(IllegalArgumentException.class,
                () -> cluster.write("balance", "v".repeat(257), null));
        assertThrows(IllegalArgumentException.class, () -> cluster.write("balance", "5000", 9));
        assertThrows(IllegalArgumentException.class, () -> cluster.toggleNode(-1));
    }

    @Test
    void revivedNodeCatchesUpFromLeader() throws Exception {
        RaftNode leader = awaitLeader();
        RaftNode victim = cluster.nodes.stream()
                .filter(n -> n.id != leader.id).findFirst().orElseThrow();
        cluster.toggleNode(victim.id);
        cluster.write("balance", "5000", null);
        cluster.write("city", "Ghaziabad", null);
        cluster.toggleNode(victim.id); // revive
        await("revived node to catch up", () ->
                "5000".equals(victim.kv.get("balance"))
                        && "Ghaziabad".equals(victim.kv.get("city"))
                        && victim.commitIndex == cluster.currentLeader().commitIndex);
    }

    @Test
    void committedDataTermAndVoteSurviveRestart() throws Exception {
        Path dataDir = Files.createTempDirectory("quorum-test-data");
        RaftCluster first = new RaftCluster(dataDir);
        first.start();
        try {
            long deadline = System.currentTimeMillis() + 12_000;
            while (first.currentLeader() == null && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            assertNotNull(first.currentLeader(), "first boot must elect a leader");
            assertEquals(Boolean.TRUE, first.write("balance", "5000", null).get("committed"));
            assertEquals(Boolean.TRUE, first.write("city", "Ghaziabad", null).get("committed"));
            int termBefore = first.currentLeader().currentTerm;
            assertTrue(termBefore >= 1);
            first.stop();

            // Simulate a full backend restart: brand-new cluster, same disk.
            RaftCluster second = new RaftCluster(dataDir);
            second.start();
            try {
                // Every node reloads its committed log + kv from disk.
                for (RaftNode n : second.nodes) {
                    assertEquals("5000", n.kv.get("balance"),
                            n.name + " must reload committed balance from disk");
                    assertEquals("Ghaziabad", n.kv.get("city"),
                            n.name + " must reload committed city from disk");
                    assertTrue(n.commitIndex >= 1, n.name + " commitIndex must survive");
                    assertTrue(n.currentTerm >= 1, n.name + " term must survive");
                }
                long deadline2 = System.currentTimeMillis() + 12_000;
                while (second.currentLeader() == null && System.currentTimeMillis() < deadline2) {
                    Thread.sleep(100);
                }
                assertNotNull(second.currentLeader(), "restarted cluster must elect a leader");
                // And it keeps working: new writes commit on top of restored state.
                assertEquals(Boolean.TRUE,
                        second.write("balance", "7500", null).get("committed"));
                long deadline3 = System.currentTimeMillis() + 12_000;
                boolean converged = false;
                while (System.currentTimeMillis() < deadline3) {
                    if (second.nodes.stream().allMatch(n -> "7500".equals(n.kv.get("balance")))) {
                        converged = true;
                        break;
                    }
                    Thread.sleep(100);
                }
                assertTrue(converged, "all nodes must converge after restart + new write");
            } finally {
                second.stop();
            }
        } finally {
            first.stop();
        }
    }

    @Test
    void resetClearsPersistedState() throws Exception {
        Path dataDir = Files.createTempDirectory("quorum-test-reset");
        RaftCluster persistent = new RaftCluster(dataDir);
        persistent.start();
        try {
            long deadline = System.currentTimeMillis() + 12_000;
            while (persistent.currentLeader() == null && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            assertEquals(Boolean.TRUE, persistent.write("balance", "5000", null).get("committed"));
            persistent.reset();
            persistent.stop();

            RaftCluster reloaded = new RaftCluster(dataDir);
            try {
                for (RaftNode n : reloaded.nodes) {
                    assertTrue(n.log.isEmpty(), n.name + " log must be empty after reset + restart");
                    assertTrue(n.kv.isEmpty(), n.name + " kv must be empty after reset + restart");
                }
            } finally {
                reloaded.stop();
            }
        } finally {
            persistent.stop();
        }
    }
}

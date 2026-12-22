package com.quorum;

import com.quorum.raft.RaftCluster;
import com.quorum.raft.RaftNode;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * REST + SSE API for Quorum. The frontend is a separate
 * deployable unit and talks to this backend only through these
 * endpoints. CORS origins are env-configurable (CORS_ORIGINS,
 * comma-separated; "*" is the default for local development).
 *
 * Error contract: invalid input -> 400 {ok:false,error,message};
 * a write the cluster safely refuses (no leader, via-node down or not
 * leader, minority partition) -> 409 {ok:false,committed:false,
 * error:"write_rejected",message} with a descriptive rejection reason.
 */
@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "${quorum.cors-origins:*}")
public class QuorumController {

    private final RaftCluster cluster;
    private final Set<SseEmitter> emitters = ConcurrentHashMap.newKeySet();
    private final AtomicLong lastStreamSendMs = new AtomicLong(0);

    public QuorumController(RaftCluster cluster) {
        this.cluster = cluster;
        // Push a fresh state snapshot to every connected frontend on
        // cluster changes (throttled so heartbeat bursts stay smooth).
        cluster.addChangeListener(kind -> pushState(false));
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        RaftNode leader = cluster.currentLeader();
        long alive = cluster.nodes.stream().filter(n -> !n.down).count();
        Map<String, Object> h = new LinkedHashMap<>();
        h.put("status", "ok");
        h.put("service", "quorum-backend");
        h.put("leaderId", leader == null ? null : leader.id);
        h.put("aliveNodes", alive);
        h.put("partitioned", cluster.partitioned);
        h.put("persistent", cluster.persistent);
        return h;
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        return cluster.state();
    }

    /**
     * Real-time stream: Server-Sent Events, named event "state" with
     * the same JSON as GET /api/state, pushed on every election,
     * replication, commit and chaos-control change. The frontend
     * falls back to polling if the stream drops.
     */
    @GetMapping(path = "/events/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        SseEmitter emitter = new SseEmitter(30 * 60 * 1000L);
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        try {
            emitter.send(SseEmitter.event().name("state").data(cluster.state()));
        } catch (IOException e) {
            emitters.remove(emitter);
        }
        return emitter;
    }

    private void pushState(boolean force) {
        if (emitters.isEmpty()) return;
        long now = System.currentTimeMillis();
        long last = lastStreamSendMs.get();
        if (!force && now - last < 150) return;
        if (!lastStreamSendMs.compareAndSet(last, now)) return;
        Map<String, Object> snapshot = cluster.state();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("state").data(snapshot));
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
            }
        }
    }

    public record WriteRequest(String key, String value, Integer via) {}

    @PostMapping("/write")
    public ResponseEntity<Map<String, Object>> write(@RequestBody(required = false) WriteRequest req) {
        if (req == null) {
            return error(HttpStatus.BAD_REQUEST, "invalid_request",
                    "Request body is required: expected JSON {key, value, via?}.");
        }
        String key = req.key() == null ? "" : req.key().trim();
        String value = req.value() == null ? "" : req.value().trim();
        try {
            Map<String, Object> result = cluster.write(key, value, req.via());
            if (Boolean.TRUE.equals(result.get("ok"))) {
                pushState(true);
                return ResponseEntity.ok(result);
            }
            Map<String, Object> body = new LinkedHashMap<>(result);
            body.put("error", "write_rejected");
            pushState(true);
            return ResponseEntity.status(HttpStatus.CONFLICT).body(body);
        } catch (IllegalArgumentException e) {
            return error(HttpStatus.BAD_REQUEST, "invalid_request", e.getMessage());
        }
    }

    @PostMapping("/nodes/{id}/toggle")
    public ResponseEntity<Map<String, Object>> toggleNode(@PathVariable int id) {
        try {
            Map<String, Object> result = cluster.toggleNode(id);
            pushState(true);
            return ResponseEntity.ok(result);
        } catch (IllegalArgumentException e) {
            return error(HttpStatus.BAD_REQUEST, "invalid_request", e.getMessage());
        }
    }

    @PostMapping("/kill-leader")
    public ResponseEntity<Map<String, Object>> killLeader() {
        Map<String, Object> result = cluster.killLeader();
        pushState(true);
        if (Boolean.TRUE.equals(result.get("ok"))) {
            return ResponseEntity.ok(result);
        }
        Map<String, Object> body = new LinkedHashMap<>(result);
        body.put("error", "no_leader");
        return ResponseEntity.status(HttpStatus.CONFLICT).body(body);
    }

    public record PartitionRequest(Boolean enabled) {}

    @PostMapping("/partition")
    public ResponseEntity<Map<String, Object>> partition(
            @RequestBody(required = false) PartitionRequest req) {
        if (req == null || req.enabled() == null) {
            return error(HttpStatus.BAD_REQUEST, "invalid_request",
                    "Request body must contain {enabled: true/false}.");
        }
        Map<String, Object> result = cluster.setPartition(req.enabled());
        pushState(true);
        return ResponseEntity.ok(result);
    }

    @PostMapping("/reset")
    public Map<String, Object> reset() {
        cluster.reset();
        pushState(true);
        return Map.of("ok", true, "message", "Cluster reset successfully.");
    }

    private ResponseEntity<Map<String, Object>> error(HttpStatus status, String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", false);
        body.put("committed", false);
        body.put("error", code);
        body.put("message", message);
        return ResponseEntity.status(status).body(body);
    }
}

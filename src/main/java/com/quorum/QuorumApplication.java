package com.quorum;

import com.quorum.raft.RaftCluster;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.nio.file.Path;

@SpringBootApplication
public class QuorumApplication {

    public static void main(String[] args) {
        SpringApplication.run(QuorumApplication.class, args);
    }

    /**
     * The Raft cluster is framework-free; Spring only hosts it.
     * Node state persists under quorum.data-dir (env QUORUM_DATA_DIR,
     * default ./data) so committed data survives a backend restart.
     * Set QUORUM_DATA_DIR to an empty value only if you deliberately
     * want an in-memory lab that forgets everything on restart.
     */
    @Bean(initMethod = "start", destroyMethod = "stop")
    public RaftCluster raftCluster(@Value("${quorum.data-dir:./data}") String dataDir) {
        if (dataDir == null || dataDir.isBlank()) {
            return new RaftCluster();
        }
        return new RaftCluster(Path.of(dataDir));
    }
}

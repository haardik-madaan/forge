package com.forge.infrastructure.persistence.jpa;

import com.forge.infrastructure.persistence.entity.WorkerEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

@Repository
public interface WorkerJpaRepository extends JpaRepository<WorkerEntity, String> {

    List<WorkerEntity> findByNamespaceId(String namespaceId);

    List<WorkerEntity> findByNamespaceIdAndStatus(String namespaceId, String status);

    @Query(value = """
            SELECT * FROM workers
            WHERE status IN ('ONLINE', 'DEGRADED')
              AND last_heartbeat_at < :cutoff
            """, nativeQuery = true)
    List<WorkerEntity> findOnlineWorkersWithHeartbeatBefore(@Param("cutoff") Instant cutoff);

    int countByNamespaceIdAndStatus(String namespaceId, String status);
}

package com.forge.infrastructure.persistence.jpa;

import com.forge.infrastructure.persistence.entity.ApiKeyEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface ApiKeyJpaRepository extends JpaRepository<ApiKeyEntity, UUID> {

    Optional<ApiKeyEntity> findByKeyHashAndRevokedFalse(String keyHash);

    @org.springframework.transaction.annotation.Transactional
    @Modifying
    @Query("UPDATE ApiKeyEntity a SET a.lastUsedAt = :now WHERE a.id = :id")
    void updateLastUsedAt(@Param("id") UUID id, @Param("now") Instant now);
}

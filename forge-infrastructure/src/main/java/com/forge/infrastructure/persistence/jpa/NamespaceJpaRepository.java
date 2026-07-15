package com.forge.infrastructure.persistence.jpa;

import com.forge.infrastructure.persistence.entity.NamespaceEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

/**
 * Spring Data JPA repository for {@link NamespaceEntity}.
 */
@Repository
public interface NamespaceJpaRepository extends JpaRepository<NamespaceEntity, String> {
}

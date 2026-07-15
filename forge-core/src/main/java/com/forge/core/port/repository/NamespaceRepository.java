package com.forge.core.port.repository;

import com.forge.core.domain.namespace.Namespace;

import java.util.List;
import java.util.Optional;

/**
 * Repository port for the {@link Namespace} aggregate.
 */
public interface NamespaceRepository {

    Namespace save(Namespace namespace);

    Optional<Namespace> findById(String id);

    List<Namespace> findAll();

    boolean existsById(String id);
}

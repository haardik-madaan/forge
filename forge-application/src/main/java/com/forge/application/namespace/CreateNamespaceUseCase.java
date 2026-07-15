package com.forge.application.namespace;

import com.forge.core.domain.job.RetryPolicy;
import com.forge.core.domain.namespace.Namespace;
import com.forge.core.domain.namespace.Namespace.NamespaceStatus;
import com.forge.core.domain.namespace.Quota;
import com.forge.core.port.repository.NamespaceRepository;
import lombok.Builder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Set;

/**
 * Use case: create a new namespace (team isolation boundary).
 *
 * <p>Only the platform team should call this endpoint (restricted by the {@code admin:namespaces} scope).
 * Namespaces are the root of all multi-tenancy in Forge.</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CreateNamespaceUseCase {

    private final NamespaceRepository namespaceRepository;

    @Transactional
    public Namespace execute(Command command) {
        if (namespaceRepository.existsById(command.id())) {
            throw new IllegalArgumentException("Namespace '%s' already exists".formatted(command.id()));
        }

        Namespace namespace = Namespace.builder()
                .id(command.id())
                .displayName(command.displayName())
                .ownerTeam(command.ownerTeam())
                .contactEmail(command.contactEmail())
                .status(NamespaceStatus.ACTIVE)
                .quota(command.quota() != null ? command.quota() : Quota.defaultQuota())
                .defaultRetryPolicy(command.defaultRetryPolicy() != null
                        ? command.defaultRetryPolicy()
                        : RetryPolicy.DEFAULT)
                .allowedJobTypes(command.allowedJobTypes() != null ? command.allowedJobTypes() : Set.of())
                .criticalPriorityEnabled(command.criticalPriorityEnabled())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();

        Namespace saved = namespaceRepository.save(namespace);
        log.info("Namespace created: id={} owner={}", saved.getId(), saved.getOwnerTeam());
        return saved;
    }

    @Builder
    public record Command(
            String id,
            String displayName,
            String ownerTeam,
            String contactEmail,
            Quota quota,
            RetryPolicy defaultRetryPolicy,
            Set<String> allowedJobTypes,
            boolean criticalPriorityEnabled
    ) {}
}

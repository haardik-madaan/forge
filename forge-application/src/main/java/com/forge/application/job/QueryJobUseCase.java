package com.forge.application.job;

import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.exception.JobNotFoundException;
import com.forge.core.port.repository.JobRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Use case: query job details and lists.
 *
 * <p>Read operations use {@code readOnly=true} transactions, which Spring routes to
 * read replicas (when configured), reducing load on the primary database.</p>
 */
@Service
@RequiredArgsConstructor
public class QueryJobUseCase {

    private final JobRepository jobRepository;

    /**
     * Returns the full details of a single job.
     *
     * @throws JobNotFoundException if the job does not exist
     */
    @Transactional(readOnly = true)
    public Job getById(UUID jobId) {
        return jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException(jobId));
    }

    /**
     * Returns jobs in the given namespace matching the given statuses.
     * Returns at most {@code limit} results ordered by created_at DESC.
     */
    @Transactional(readOnly = true)
    public List<Job> listByNamespaceAndStatus(String namespace, Set<JobStatus> statuses, int limit) {
        return jobRepository.findByNamespaceAndStatus(namespace, statuses, limit);
    }
}

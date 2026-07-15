package com.forge.infrastructure.cache.redis;

import com.forge.core.port.cache.LeaseStore;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Redis-based implementation of {@link LeaseStore}.
 *
 * <p>Leases are stored in Redis with the key {@code forge:lease:{jobId}} and value {@code workerId}.</p>
 *
 * <p>All operations are atomic — using Redis SET NX PX or Lua scripts — to prevent
 * race conditions between concurrent workers competing for the same job.</p>
 *
 * <p><b>Redis key lifecycle</b>:</p>
 * <ul>
 *   <li>Worker acquires lease: SET NX PX {ttlMs}</li>
 *   <li>Worker sends heartbeat: refreshes TTL via Lua script</li>
 *   <li>Worker completes job: DEL key (also via Lua to verify ownership)</li>
 *   <li>Heartbeat Monitor on stale worker: FORCEFUL DEL key</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisLeaseStore implements LeaseStore {

    private static final String KEY_PREFIX = "forge:lease:";

    private final StringRedisTemplate redisTemplate;
    private final MeterRegistry meterRegistry;

    /** Lua script: only DELETE the key if the current value matches workerId. */
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """,
            Long.class
    );

    /** Lua script: extend TTL only if the current value matches workerId. */
    private static final DefaultRedisScript<Long> EXTEND_SCRIPT = new DefaultRedisScript<>(
            """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('pexpire', KEYS[1], ARGV[2])
            else
                return 0
            end
            """,
            Long.class
    );

    @Override
    public boolean acquireLease(UUID jobId, String workerId, Duration ttl) {
        String key = leaseKey(jobId);
        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(key, workerId, ttl);

        boolean success = Boolean.TRUE.equals(acquired);

        meterRegistry.counter("forge.lease.acquire",
                "result", success ? "acquired" : "rejected").increment();

        if (success) {
            log.debug("Lease acquired: jobId={} workerId={} ttl={}", jobId, workerId, ttl);
        } else {
            log.debug("Lease rejected (held by another worker): jobId={}", jobId);
        }

        return success;
    }

    @Override
    public boolean releaseLease(UUID jobId, String workerId) {
        String key = leaseKey(jobId);
        Long result = redisTemplate.execute(RELEASE_SCRIPT, List.of(key), workerId);
        boolean released = Long.valueOf(1L).equals(result);

        if (released) {
            log.debug("Lease released: jobId={} workerId={}", jobId, workerId);
        } else {
            log.warn("Could not release lease for jobId={}: not held by workerId={}", jobId, workerId);
        }

        return released;
    }

    @Override
    public boolean extendLease(UUID jobId, String workerId, Duration extension) {
        String key = leaseKey(jobId);
        Long result = redisTemplate.execute(EXTEND_SCRIPT,
                List.of(key), workerId, String.valueOf(extension.toMillis()));
        return Long.valueOf(1L).equals(result);
    }

    @Override
    public Optional<String> getLeaseholder(UUID jobId) {
        return Optional.ofNullable(redisTemplate.opsForValue().get(leaseKey(jobId)));
    }

    @Override
    public void forceReleaseLease(UUID jobId) {
        redisTemplate.delete(leaseKey(jobId));
        log.info("Force released lease for jobId={}", jobId);
    }

    private String leaseKey(UUID jobId) {
        return KEY_PREFIX + jobId;
    }
}

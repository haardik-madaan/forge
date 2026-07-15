package com.forge.core.exception;

/** Thrown when a requested job cannot be found by the given ID or idempotency key. */
public class JobNotFoundException extends RuntimeException {
    public JobNotFoundException(Object id) {
        super("Job not found: " + id);
    }
}

package com.forge.core.exception;

/** Thrown when a namespace quota (rate limit, concurrency, payload size) is exceeded. */
public class QuotaExceededException extends RuntimeException {
    public QuotaExceededException(String message) {
        super(message);
    }
}

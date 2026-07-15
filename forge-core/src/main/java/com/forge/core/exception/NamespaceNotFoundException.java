package com.forge.core.exception;

/** Thrown when a namespace is not found by ID. */
public class NamespaceNotFoundException extends RuntimeException {
    public NamespaceNotFoundException(String id) {
        super("Namespace not found: " + id);
    }
}

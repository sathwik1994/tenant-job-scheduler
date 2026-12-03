package com.matillion.scheduler;

import java.util.Objects;

/**
 * Identifies a tenant. A value type so it can be used as a map key and compared
 * by value rather than by reference.
 */
public record TenantId(String value) {

    public TenantId {
        Objects.requireNonNull(value, "tenant id value");
        if (value.isBlank()) {
            throw new IllegalArgumentException("tenant id must not be blank");
        }
    }

    public static TenantId of(String value) {
        return new TenantId(value);
    }

    @Override
    public String toString() {
        return value;
    }
}

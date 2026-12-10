package com.local.ragingressqueue.adapter.infra.rawarchive;

import com.local.ragingressqueue.rawarchive.config.RawArchiveProperties;
import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.List;

/**
 * Config-backed token store ({@code rag-ingress.raw-archive.credentials}).
 * Comparison is constant-time per entry and the presented credential is never logged.
 */
public class InMemoryRawArchiveCredentialStore implements RawArchiveCredentialStore {

    private record Entry(byte[] token, String machineId, Instant expiresAt) {}

    private final List<Entry> entries;
    private final Clock clock;

    public InMemoryRawArchiveCredentialStore(List<RawArchiveProperties.Credential> credentials) {
        this(credentials, Clock.systemUTC());
    }

    public InMemoryRawArchiveCredentialStore(List<RawArchiveProperties.Credential> credentials, Clock clock) {
        this.clock = clock;
        this.entries = credentials.stream()
            .filter(c -> c.getToken() != null && !c.getToken().isBlank()
                && c.getMachineId() != null && !c.getMachineId().isBlank())
            .map(c -> new Entry(c.getToken().getBytes(StandardCharsets.UTF_8), c.getMachineId(), c.getExpiresAt()))
            .toList();
    }

    @Override
    public Verification verify(String credential) {
        if (credential == null || credential.isBlank()) {
            return Verification.invalid();
        }
        byte[] presented = credential.getBytes(StandardCharsets.UTF_8);
        Verification result = Verification.invalid();
        for (Entry entry : entries) {
            if (MessageDigest.isEqual(entry.token(), presented)) {
                if (entry.expiresAt() != null && !clock.instant().isBefore(entry.expiresAt())) {
                    result = Verification.unavailable();
                } else {
                    result = Verification.valid(entry.machineId());
                }
            }
        }
        return result;
    }
}

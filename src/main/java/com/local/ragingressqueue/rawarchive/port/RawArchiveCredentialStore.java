package com.local.ragingressqueue.rawarchive.port;

/**
 * Machine credential verification for the raw-archive ingress lane (design §5.7).
 * Implementations must never log the presented credential.
 */
public interface RawArchiveCredentialStore {

    enum Status {
        /** Credential recognized; {@code machineId} is derived from it server-side. */
        VALID,
        /** Credential unknown or revoked. Maps to 403. */
        INVALID,
        /** Credential expired/rotating, or store temporarily unavailable. Maps to 401. */
        UNAVAILABLE
    }

    record Verification(Status status, String machineId) {
        public static Verification valid(String machineId) {
            return new Verification(Status.VALID, machineId);
        }

        public static Verification invalid() {
            return new Verification(Status.INVALID, null);
        }

        public static Verification unavailable() {
            return new Verification(Status.UNAVAILABLE, null);
        }
    }

    Verification verify(String credential);
}

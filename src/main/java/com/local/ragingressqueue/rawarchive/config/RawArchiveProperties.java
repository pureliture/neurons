package com.local.ragingressqueue.rawarchive.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Configuration for the raw-archive ingress lane. No secret has a hardcoded default. */
@ConfigurationProperties("rag-ingress.raw-archive")
public class RawArchiveProperties {

    /** 256 MiB. */
    public static final long DEFAULT_MAX_SIZE_BYTES = 256L * 1024 * 1024;

    private long maxSizeBytes = DEFAULT_MAX_SIZE_BYTES;
    private String workerUrl = "";
    private String workerInternalToken = "";
    private int connectTimeoutMs = 5_000;
    private int readTimeoutMs = 120_000;
    private String freshnessWorkerUrl = "";
    private int freshnessConnectTimeoutMs = 5_000;
    private int freshnessReadTimeoutMs = 10_000;
    private List<Credential> credentials = new ArrayList<>();

    /** One machine credential of the configurable token store. */
    public static class Credential {
        private String token = "";
        private String machineId = "";
        private Instant expiresAt;

        public String getToken() {
            return token;
        }

        public void setToken(String token) {
            this.token = token;
        }

        public String getMachineId() {
            return machineId;
        }

        public void setMachineId(String machineId) {
            this.machineId = machineId;
        }

        public Instant getExpiresAt() {
            return expiresAt;
        }

        public void setExpiresAt(Instant expiresAt) {
            this.expiresAt = expiresAt;
        }
    }

    public long getMaxSizeBytes() {
        return maxSizeBytes;
    }

    public void setMaxSizeBytes(long maxSizeBytes) {
        this.maxSizeBytes = maxSizeBytes;
    }

    public String getWorkerUrl() {
        return workerUrl;
    }

    public void setWorkerUrl(String workerUrl) {
        this.workerUrl = workerUrl;
    }

    public String getWorkerInternalToken() {
        return workerInternalToken;
    }

    public void setWorkerInternalToken(String workerInternalToken) {
        this.workerInternalToken = workerInternalToken;
    }

    public int getConnectTimeoutMs() {
        return connectTimeoutMs;
    }

    public void setConnectTimeoutMs(int connectTimeoutMs) {
        this.connectTimeoutMs = connectTimeoutMs;
    }

    public int getReadTimeoutMs() {
        return readTimeoutMs;
    }

    public void setReadTimeoutMs(int readTimeoutMs) {
        this.readTimeoutMs = readTimeoutMs;
    }

    public String getFreshnessWorkerUrl() {
        return freshnessWorkerUrl;
    }

    public void setFreshnessWorkerUrl(String freshnessWorkerUrl) {
        this.freshnessWorkerUrl = freshnessWorkerUrl;
    }

    public int getFreshnessConnectTimeoutMs() {
        return freshnessConnectTimeoutMs;
    }

    public void setFreshnessConnectTimeoutMs(int freshnessConnectTimeoutMs) {
        this.freshnessConnectTimeoutMs = freshnessConnectTimeoutMs;
    }

    public int getFreshnessReadTimeoutMs() {
        return freshnessReadTimeoutMs;
    }

    public void setFreshnessReadTimeoutMs(int freshnessReadTimeoutMs) {
        this.freshnessReadTimeoutMs = freshnessReadTimeoutMs;
    }

    public List<Credential> getCredentials() {
        return credentials;
    }

    public void setCredentials(List<Credential> credentials) {
        this.credentials = credentials;
    }
}

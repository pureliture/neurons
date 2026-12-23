package com.local.ragingressqueue.common.config;

import com.local.ragingressqueue.adapter.infra.rawarchive.HttpRawArchiveWorkerClient;
import com.local.ragingressqueue.adapter.infra.rawarchive.HttpRawArchiveFreshnessReportClient;
import com.local.ragingressqueue.adapter.infra.rawarchive.InMemoryRawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.config.RawArchiveProperties;
import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.port.RawArchiveFreshnessReportPort;
import com.local.ragingressqueue.rawarchive.port.RawArchiveWorkerPort;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@Configuration
@Profile("api")
@EnableConfigurationProperties(RawArchiveProperties.class)
public class RawArchiveConfiguration {

    @Bean
    RawArchiveCredentialStore rawArchiveCredentialStore(RawArchiveProperties properties) {
        return new InMemoryRawArchiveCredentialStore(properties.getCredentials());
    }

    @Bean
    RawArchiveWorkerPort rawArchiveWorkerPort(RawArchiveProperties properties) {
        return new HttpRawArchiveWorkerClient(
            properties.getWorkerUrl(),
            properties.getWorkerInternalToken(),
            properties.getConnectTimeoutMs(),
            properties.getReadTimeoutMs());
    }

    @Bean
    RawArchiveFreshnessReportPort rawArchiveFreshnessReportPort(RawArchiveProperties properties) {
        String freshnessWorkerUrl = properties.getFreshnessWorkerUrl();
        if (freshnessWorkerUrl == null || freshnessWorkerUrl.isBlank()) {
            freshnessWorkerUrl =
                HttpRawArchiveFreshnessReportClient.deriveWorkerUrl(properties.getWorkerUrl());
        }
        return new HttpRawArchiveFreshnessReportClient(
            freshnessWorkerUrl,
            properties.getWorkerInternalToken(),
            properties.getFreshnessConnectTimeoutMs(),
            properties.getFreshnessReadTimeoutMs());
    }
}

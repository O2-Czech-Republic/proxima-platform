/*
 * Copyright 2017-2026 O2 Czech Republic, a.s.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package cz.o2.proxima.direct.io.elasticsearch;

import cz.o2.proxima.internal.com.google.common.annotations.VisibleForTesting;
import cz.o2.proxima.internal.com.google.common.base.Preconditions;
import cz.o2.proxima.internal.com.google.common.base.Splitter;
import jakarta.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.Executor;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

/**
 * Factory utilities for constructing JDK {@link HttpClient} instances configured for Elasticsearch.
 */
@Slf4j
public final class ElasticsearchClients {

  private static final int DEFAULT_PORT = 9200;

  /** Client connection, TLS, authentication, and retry configuration. */
  @Value
  @Builder
  public static class Configuration {
    @Builder.Default String scheme = ElasticsearchAccessor.DEFAULT_SCHEME;
    @Builder.Default String hostnames = "";
    @Builder.Default int connectTimeoutMs = ElasticsearchAccessor.DEFAULT_CONNECT_TIMEOUT_MS;
    @Builder.Default int socketTimeoutMs = ElasticsearchAccessor.DEFAULT_SOCKET_TIMEOUT_MS;

    @Builder.Default
    int connectionRequestTimeoutMs = ElasticsearchAccessor.DEFAULT_CONNECTION_REQUEST_MS;

    @Builder.Default String keystoreType = ElasticsearchAccessor.DEFAULT_KEYSTORE_TYPE;
    @Builder.Default String keystorePath = "";
    @Builder.Default String keystorePassword = "";
    @Builder.Default String truststoreType = "";
    @Builder.Default String truststorePath = "";
    @Builder.Default String truststorePassword = "";
    @Builder.Default String caCertPath = "";
    @Builder.Default String username = "";
    @Builder.Default String password = "";
    @Builder.Default String apiKey = "";
    @Builder.Default String bearerToken = "";
    @Builder.Default int maxRetries = ElasticsearchAccessor.DEFAULT_MAX_RETRIES;
    @Builder.Default int retryInitialDelayMs = ElasticsearchAccessor.DEFAULT_RETRY_INITIAL_DELAY_MS;
    @Builder.Default int retryMaxDelayMs = ElasticsearchAccessor.DEFAULT_RETRY_MAX_DELAY_MS;
  }

  /**
   * Create a JDK {@link HttpClient} configured for Elasticsearch REST API communication.
   *
   * <p>Explicitly forces HTTP/1.1 to avoid cleartext {@code h2c} upgrade incompatibilities with
   * Elasticsearch's Netty HTTP server.
   *
   * @param config client configuration
   * @param executor optional executor for async HTTP client tasks
   * @return configured {@link HttpClient}
   */
  public static HttpClient createHttpClient(Configuration config, @Nullable Executor executor) {
    HttpClient.Builder builder =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofMillis(config.getConnectTimeoutMs()));

    if (executor != null) {
      builder.executor(executor);
    }

    if ("https".equalsIgnoreCase(config.getScheme())) {
      builder.sslContext(createSslContext(config));
    }

    return builder.build();
  }

  /**
   * Parse comma-separated {@code host[:port]} authority string into base HTTP/HTTPS URIs.
   *
   * @param hostnames comma-separated hosts (default port 9200)
   * @param scheme {@code http} or {@code https}
   * @return list of base endpoint URIs
   */
  @VisibleForTesting
  static List<URI> parseHosts(String hostnames, String scheme) {
    String normalizedScheme = validateScheme(scheme);
    Preconditions.checkArgument(
        hostnames != null && !hostnames.trim().isEmpty(), "Hostnames must not be empty");

    List<URI> hosts = new ArrayList<>();
    for (String entry : Splitter.on(',').split(hostnames)) {
      String trimmed = entry.trim();
      if (trimmed.isEmpty()) {
        throw new IllegalArgumentException("Empty host entry in hostnames: " + hostnames);
      }
      List<String> parts = Splitter.on(':').splitToList(trimmed);
      final String host;
      final int port;
      if (parts.size() == 1) {
        host = parts.get(0);
        port = DEFAULT_PORT;
      } else if (parts.size() == 2) {
        host = parts.get(0);
        try {
          port = Integer.parseInt(parts.get(1));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException("Invalid address " + trimmed, e);
        }
      } else {
        throw new IllegalArgumentException("Invalid address " + trimmed);
      }
      if (host.isEmpty() || port < 1 || port > 65535) {
        throw new IllegalArgumentException("Invalid address " + trimmed);
      }
      hosts.add(URI.create(normalizedScheme + "://" + host + ":" + port));
    }
    return hosts;
  }

  static String validateScheme(String scheme) {
    Preconditions.checkArgument(scheme != null, "Scheme must not be null");
    String normalized = scheme.trim().toLowerCase(Locale.ROOT);
    Preconditions.checkArgument(
        "http".equals(normalized) || "https".equals(normalized),
        "Unsupported elasticsearch.scheme: %s. Supported values: http, https",
        scheme);
    return normalized;
  }

  /**
   * Build the HTTP {@code Authorization} header value from the configured authentication settings.
   *
   * @param config client configuration
   * @return optional {@code Authorization} header value
   */
  static Optional<String> buildAuthorizationHeader(Configuration config) {
    boolean hasUsername = !config.getUsername().isEmpty();
    boolean hasPassword = !config.getPassword().isEmpty();
    boolean hasBasic = hasUsername || hasPassword;
    boolean hasApiKey = !config.getApiKey().isEmpty();
    boolean hasBearer = !config.getBearerToken().isEmpty();

    int configuredCount = (hasBasic ? 1 : 0) + (hasApiKey ? 1 : 0) + (hasBearer ? 1 : 0);
    Preconditions.checkArgument(
        configuredCount <= 1,
        "Only one authentication mechanism (username/password, api-key, or bearer-token) "
            + "can be configured at a time");

    if (hasBasic) {
      Preconditions.checkArgument(
          hasUsername && hasPassword,
          "Both elasticsearch.username and elasticsearch.password must be configured "
              + "for Basic authentication");
      String encoded =
          Base64.getEncoder()
              .encodeToString(
                  (config.getUsername() + ":" + config.getPassword())
                      .getBytes(StandardCharsets.UTF_8));
      return Optional.of("Basic " + encoded);
    }
    if (hasApiKey) {
      return Optional.of("ApiKey " + config.getApiKey());
    }
    if (hasBearer) {
      return Optional.of("Bearer " + config.getBearerToken());
    }
    return Optional.empty();
  }

  /**
   * Build an {@link SSLContext} supporting optional client keystore (mTLS) and either a truststore
   * or a PEM CA certificate file.
   *
   * @param config client configuration
   * @return initialized {@link SSLContext}
   */
  @VisibleForTesting
  static SSLContext createSslContext(Configuration config) {
    Preconditions.checkArgument(
        config.getTruststorePath().isEmpty() || config.getCaCertPath().isEmpty(),
        "Cannot configure both elasticsearch.truststore-path and elasticsearch.ca-cert-path");

    try {
      KeyManager[] keyManagers = loadKeyManagers(config);
      TrustManager[] trustManagers = loadTrustManagers(config);
      SSLContext sslContext = SSLContext.getInstance("TLS");
      sslContext.init(keyManagers, trustManagers, null);
      return sslContext;
    } catch (GeneralSecurityException e) {
      throw new IllegalArgumentException("Cannot initialize SSLContext", e);
    }
  }

  private static @Nullable KeyManager[] loadKeyManagers(Configuration config) {
    if (config.getKeystorePath().isEmpty()) {
      log.debug("No client keystore configured.");
      return null;
    }
    try {
      String pass = config.getKeystorePassword().isEmpty() ? null : config.getKeystorePassword();
      log.info(
          "Using keystore: {}, Password protected: {}", config.getKeystorePath(), pass != null);
      KeyStore keyStore = loadKeyStore(config.getKeystorePath(), pass, config.getKeystoreType());
      KeyManagerFactory kmf =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      kmf.init(keyStore, pass == null ? null : pass.toCharArray());
      return kmf.getKeyManagers();
    } catch (GeneralSecurityException e) {
      throw new IllegalArgumentException("Cannot load keystore: " + config.getKeystorePath(), e);
    }
  }

  private static @Nullable TrustManager[] loadTrustManagers(Configuration config) {
    if (!config.getTruststorePath().isEmpty()) {
      try {
        String pass =
            config.getTruststorePassword().isEmpty() ? null : config.getTruststorePassword();
        String type =
            config.getTruststoreType().isEmpty()
                ? config.getKeystoreType()
                : config.getTruststoreType();
        log.info(
            "Using truststore: {}, type: {}, Password protected: {}",
            config.getTruststorePath(),
            type,
            pass != null);
        KeyStore trustStore = loadKeyStore(config.getTruststorePath(), pass, type);
        TrustManagerFactory tmf =
            TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);
        return tmf.getTrustManagers();
      } catch (GeneralSecurityException e) {
        throw new IllegalArgumentException(
            "Cannot load truststore: " + config.getTruststorePath(), e);
      }
    }

    if (!config.getCaCertPath().isEmpty()) {
      try {
        log.info("Using PEM CA certificate: {}", config.getCaCertPath());
        KeyStore trustStore = loadPemCaCerts(config.getCaCertPath());
        TrustManagerFactory tmf =
            TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);
        return tmf.getTrustManagers();
      } catch (GeneralSecurityException e) {
        throw new IllegalArgumentException(
            "Cannot load CA certificate: " + config.getCaCertPath(), e);
      }
    }

    log.debug("No custom truststore or CA certificate configured; using JVM defaults.");
    return null;
  }

  private static KeyStore loadKeyStore(
      String keyStorePath, @Nullable String keyStorePassword, String keyStoreType)
      throws GeneralSecurityException {
    KeyStore keyStore = KeyStore.getInstance(keyStoreType);
    File keyStoreFile = new File(keyStorePath);
    if (!keyStoreFile.exists()) {
      throw new IllegalArgumentException("Couldn't find file: " + keyStorePath);
    }
    char[] passwordChars = keyStorePassword == null ? null : keyStorePassword.toCharArray();
    try (InputStream is = Files.newInputStream(keyStoreFile.toPath())) {
      keyStore.load(is, passwordChars);
    } catch (IOException e) {
      throw new IllegalArgumentException("Couldn't load file: " + keyStorePath, e);
    }
    return keyStore;
  }

  private static KeyStore loadPemCaCerts(String caCertPath) throws GeneralSecurityException {
    File certFile = new File(caCertPath);
    if (!certFile.exists()) {
      throw new IllegalArgumentException("Couldn't find file: " + caCertPath);
    }
    try (InputStream is = Files.newInputStream(certFile.toPath())) {
      CertificateFactory cf = CertificateFactory.getInstance("X.509");
      Collection<? extends Certificate> certs = cf.generateCertificates(is);
      if (certs.isEmpty()) {
        throw new IllegalArgumentException("No X.509 certificates found in file: " + caCertPath);
      }
      KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
      keyStore.load(null, null);
      int i = 0;
      for (Certificate cert : certs) {
        keyStore.setCertificateEntry("ca-" + i++, cert);
      }
      return keyStore;
    } catch (IOException e) {
      throw new IllegalArgumentException("Couldn't load CA certificate file: " + caCertPath, e);
    }
  }

  private ElasticsearchClients() {}
}

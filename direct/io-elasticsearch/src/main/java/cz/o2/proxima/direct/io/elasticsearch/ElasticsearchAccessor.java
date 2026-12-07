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

import cz.o2.proxima.core.repository.EntityDescriptor;
import cz.o2.proxima.core.storage.AbstractStorage.SerializableAbstractStorage;
import cz.o2.proxima.core.util.Classpath;
import cz.o2.proxima.direct.core.AttributeWriterBase;
import cz.o2.proxima.direct.core.Context;
import cz.o2.proxima.direct.core.DataAccessor;
import cz.o2.proxima.direct.core.commitlog.CommitLogReader;
import cz.o2.proxima.internal.com.google.common.annotations.VisibleForTesting;
import cz.o2.proxima.internal.com.google.common.base.Preconditions;
import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/** {@link DataAccessor} for Elasticsearch (7.x, 8.x, and 9.x) write-only bulk sinks. */
@Slf4j
public class ElasticsearchAccessor extends SerializableAbstractStorage implements DataAccessor {

  private static final long serialVersionUID = 1L;

  private static final String CFG_PREFIX = "elasticsearch.";

  static final String DEFAULT_SCHEME = "http";
  static final int DEFAULT_CONNECT_TIMEOUT_MS = 5_000;
  static final int DEFAULT_CONNECTION_REQUEST_MS = 10_000;
  static final int DEFAULT_SOCKET_TIMEOUT_MS = 60_000;
  static final int DEFAULT_CONCURRENT_REQUESTS = 1;
  static final int DEFAULT_BATCH_SIZE = 100;
  static final String DEFAULT_KEYSTORE_TYPE = "PKCS12";
  static final int DEFAULT_BULK_SIZE_MB = 10;
  static final int DEFAULT_MAX_RETRIES = 3;
  static final int DEFAULT_RETRY_INITIAL_DELAY_MS = 100;
  static final int DEFAULT_RETRY_MAX_DELAY_MS = 10_000;
  static final OpType DEFAULT_OP_TYPE = OpType.INDEX;

  /** Elasticsearch bulk write operation type for upsert elements. */
  public enum OpType {
    /** Standard upsert ({@code index} action). */
    INDEX("index"),
    /** Append-only insert ({@code create} action), required for Elasticsearch data streams. */
    CREATE("create");

    @Getter private final String actionName;

    OpType(String actionName) {
      this.actionName = actionName;
    }

    /**
     * Parse {@link OpType} from configuration string.
     *
     * @param value {@code index} or {@code create} (case-insensitive)
     * @return parsed {@link OpType}
     */
    public static OpType parse(String value) {
      Preconditions.checkArgument(value != null, "elasticsearch.op-type must not be null");
      String normalized = value.trim().toLowerCase(Locale.ROOT);
      switch (normalized) {
        case "index":
          return INDEX;
        case "create":
          return CREATE;
        default:
          throw new IllegalArgumentException(
              "Unsupported elasticsearch.op-type: " + value + ". Supported values: index, create");
      }
    }
  }

  @Getter private final Map<String, Object> cfg;
  @Getter private final String scheme;
  @Getter private final String indexName;
  @Getter private final int connectTimeoutMs;
  @Getter private final int connectionRequestTimeoutMs;
  @Getter private final int socketTimeoutMs;
  @Getter private final int concurrentRequests;
  @Getter private final int batchSize;
  @Getter private final String keystoreType;
  @Getter private final String keystorePath;
  @Getter private final String keystorePassword;
  @Getter private final String truststoreType;
  @Getter private final String truststorePath;
  @Getter private final String truststorePassword;
  @Getter private final String caCertPath;
  @Getter private final String username;
  @Getter private final String password;
  @Getter private final String apiKey;
  @Getter private final String bearerToken;
  @Getter private final OpType opType;
  @Getter private final String pipeline;
  @Getter private final int maxRetries;
  @Getter private final int retryInitialDelayMs;
  @Getter private final int retryMaxDelayMs;
  @Getter private final DocumentFormatter documentFormatter;
  @Getter private final int flushIntervalMs;
  @Getter private final int bulkSizeMb;

  public ElasticsearchAccessor(EntityDescriptor entityDesc, URI uri, Map<String, Object> cfg) {
    super(entityDesc, uri);
    this.cfg = cfg;
    this.scheme = ElasticsearchClients.validateScheme(getStringConfig("scheme", DEFAULT_SCHEME));
    this.connectTimeoutMs = getIntConfig("connect-timeout-ms", DEFAULT_CONNECT_TIMEOUT_MS);
    this.connectionRequestTimeoutMs =
        getIntConfig("connection-request-timeout-ms", DEFAULT_CONNECTION_REQUEST_MS);
    this.socketTimeoutMs = getIntConfig("socket-timeout-ms", DEFAULT_SOCKET_TIMEOUT_MS);
    this.concurrentRequests =
        getIntConfig("concurrent-batch-requests", DEFAULT_CONCURRENT_REQUESTS);
    this.batchSize = getIntConfig("batch-size", DEFAULT_BATCH_SIZE);
    this.keystoreType = getStringConfig("keystore-type", DEFAULT_KEYSTORE_TYPE);
    this.keystorePath = getStringConfig("keystore-path");
    this.keystorePassword = getStringConfig("keystore-password");
    this.truststoreType = getStringConfig("truststore-type", this.keystoreType);
    this.truststorePath = getStringConfig("truststore-path");
    this.truststorePassword = getStringConfig("truststore-password");
    this.caCertPath = getStringConfig("ca-cert-path");
    this.username = getStringConfig("username");
    this.password = getStringConfig("password");
    this.apiKey = getStringConfig("api-key");
    this.bearerToken = getStringConfig("bearer-token");
    this.opType = OpType.parse(getStringConfig("op-type", DEFAULT_OP_TYPE.getActionName()));
    this.pipeline = getStringConfig("pipeline");
    this.maxRetries = getIntConfig("max-retries", DEFAULT_MAX_RETRIES);
    this.retryInitialDelayMs =
        getIntConfig("retry-initial-delay-ms", DEFAULT_RETRY_INITIAL_DELAY_MS);
    this.retryMaxDelayMs = getIntConfig("retry-max-delay-ms", DEFAULT_RETRY_MAX_DELAY_MS);
    this.indexName = parseIndexName(uri);
    this.documentFormatter =
        Classpath.newInstance(
            getStringConfig("document-formatter", DocumentFormatter.Default.class.getName()),
            DocumentFormatter.class);
    this.flushIntervalMs = getIntConfig("flush-interval-ms", 0);
    this.bulkSizeMb = getIntConfig("bulk-size-mb", DEFAULT_BULK_SIZE_MB);

    validateConfiguration(uri);
  }

  private void validateConfiguration(URI uri) {
    Preconditions.checkArgument(
        connectTimeoutMs > 0, "elasticsearch.connect-timeout-ms must be positive");
    Preconditions.checkArgument(
        connectionRequestTimeoutMs > 0,
        "elasticsearch.connection-request-timeout-ms must be positive");
    Preconditions.checkArgument(
        socketTimeoutMs > 0, "elasticsearch.socket-timeout-ms must be positive");
    Preconditions.checkArgument(
        concurrentRequests >= 0, "elasticsearch.concurrent-batch-requests must be non-negative");
    Preconditions.checkArgument(batchSize >= 1, "elasticsearch.batch-size must be >= 1");
    Preconditions.checkArgument(bulkSizeMb >= 1, "elasticsearch.bulk-size-mb must be >= 1");
    Preconditions.checkArgument(
        flushIntervalMs >= 0, "elasticsearch.flush-interval-ms must be non-negative");
    Preconditions.checkArgument(maxRetries >= 0, "elasticsearch.max-retries must be non-negative");
    Preconditions.checkArgument(
        retryInitialDelayMs >= 0, "elasticsearch.retry-initial-delay-ms must be non-negative");
    Preconditions.checkArgument(
        retryMaxDelayMs >= retryInitialDelayMs,
        "elasticsearch.retry-max-delay-ms must be >= elasticsearch.retry-initial-delay-ms");
    Preconditions.checkArgument(
        truststorePath.isEmpty() || caCertPath.isEmpty(),
        "Cannot configure both elasticsearch.truststore-path and elasticsearch.ca-cert-path");

    ElasticsearchClients.Configuration clientConfig = createClientConfiguration();
    ElasticsearchClients.parseHosts(uri.getAuthority(), scheme);
    ElasticsearchClients.buildAuthorizationHeader(clientConfig);
  }

  /**
   * Extract the Elasticsearch index or data stream name from the storage URI path.
   *
   * @param uri storage URI
   * @return index name
   */
  @VisibleForTesting
  public static String parseIndexName(URI uri) {
    String path = uri.getPath();
    while (path.endsWith("/")) {
      path = path.substring(0, path.length() - 1);
    }
    if (path.length() <= 1) {
      throw new IllegalArgumentException(
          "Invalid path in elastic URI " + uri + ". The path represents name of index");
    }
    return path.substring(1);
  }

  @Override
  public Optional<AttributeWriterBase> getWriter(Context context) {
    if (getUri().getScheme().startsWith("elastic")) {
      return Optional.of(new ElasticsearchWriter(this));
    }

    return Optional.empty();
  }

  @Override
  public Optional<CommitLogReader> getCommitLogReader(Context context) {
    return Optional.empty();
  }

  /**
   * Build client configuration derived from this accessor's settings.
   *
   * @return client {@link ElasticsearchClients.Configuration}
   */
  public ElasticsearchClients.Configuration createClientConfiguration() {
    return ElasticsearchClients.Configuration.builder()
        .scheme(scheme)
        .hostnames(getUri().getAuthority())
        .connectTimeoutMs(connectTimeoutMs)
        .socketTimeoutMs(socketTimeoutMs)
        .connectionRequestTimeoutMs(connectionRequestTimeoutMs)
        .keystoreType(keystoreType)
        .keystorePath(keystorePath)
        .keystorePassword(keystorePassword)
        .truststoreType(truststoreType)
        .truststorePath(truststorePath)
        .truststorePassword(truststorePassword)
        .caCertPath(caCertPath)
        .username(username)
        .password(password)
        .apiKey(apiKey)
        .bearerToken(bearerToken)
        .maxRetries(maxRetries)
        .retryInitialDelayMs(retryInitialDelayMs)
        .retryMaxDelayMs(retryMaxDelayMs)
        .build();
  }

  ElasticsearchBulkClient createBulkClient() {
    return ElasticsearchBulkClient.create(createClientConfiguration(), pipeline);
  }

  /**
   * Optional flush interval duration when {@code elasticsearch.flush-interval-ms} is positive.
   *
   * @return flush interval duration or {@link Optional#empty()} if periodic flushing is disabled
   */
  public Optional<Duration> getFlushInterval() {
    return flushIntervalMs > 0 ? Optional.of(Duration.ofMillis(flushIntervalMs)) : Optional.empty();
  }

  private int getIntConfig(String key, int defaultValue) {
    return Integer.parseInt(cfg.getOrDefault(CFG_PREFIX + key, defaultValue).toString());
  }

  private String getStringConfig(String key) {
    return getStringConfig(key, "");
  }

  private String getStringConfig(String key, String defaultValue) {
    return cfg.getOrDefault(CFG_PREFIX + key, defaultValue).toString();
  }
}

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

import static cz.o2.proxima.direct.io.elasticsearch.ElasticsearchAccessor.*;
import static org.junit.jupiter.api.Assertions.*;

import cz.o2.proxima.core.repository.Repository;
import cz.o2.proxima.core.util.TestUtils;
import cz.o2.proxima.direct.core.DirectDataOperator;
import cz.o2.proxima.internal.com.google.common.collect.ImmutableMap;
import cz.o2.proxima.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ElasticsearchAccessorTest {

  private static final String MODEL =
      "{\n"
          + "  entities: {\n"
          + "    test {\n"
          + "      attributes {\n"
          + "        data: { scheme: \"string\" }\n"
          + "      }\n"
          + "    }\n"
          + "  }\n"
          + "\n"
          + "  attributeFamilies: {\n"
          + "    test_storage_stream {\n"
          + "      entity: test\n"
          + "      attributes: [ data ]\n"
          + "      storage: \"inmem:///test_inmem\"\n"
          + "      type: primary\n"
          + "      access: commit-log\n"
          + "    }\n"
          + "  }\n"
          + "\n"
          + "}\n";

  private final Repository repository = Repository.ofTest(ConfigFactory.parseString(MODEL));

  @Test
  void testConfigurationDefault() {
    ElasticsearchAccessor accessor =
        new ElasticsearchAccessor(
            repository.getEntity("test"),
            URI.create("elastic://example.com/my_index"),
            Collections.emptyMap());
    assertEquals(DEFAULT_SCHEME, accessor.getScheme());
    assertEquals(DEFAULT_CONNECT_TIMEOUT_MS, accessor.getConnectTimeoutMs());
    assertEquals(DEFAULT_CONNECTION_REQUEST_MS, accessor.getConnectionRequestTimeoutMs());
    assertEquals(DEFAULT_SOCKET_TIMEOUT_MS, accessor.getSocketTimeoutMs());
    assertEquals(DEFAULT_CONCURRENT_REQUESTS, accessor.getConcurrentRequests());
    assertEquals(DEFAULT_BATCH_SIZE, accessor.getBatchSize());
    assertEquals(DEFAULT_BULK_SIZE_MB, accessor.getBulkSizeMb());
    assertEquals(0, accessor.getFlushIntervalMs());
    assertEquals(Optional.empty(), accessor.getFlushInterval());
    assertEquals("my_index", accessor.getIndexName());
    assertEquals(DEFAULT_KEYSTORE_TYPE, accessor.getKeystoreType());
    assertEquals(DEFAULT_KEYSTORE_TYPE, accessor.getTruststoreType());
    assertEquals("", accessor.getKeystorePassword());
    assertEquals("", accessor.getKeystorePath());
    assertEquals("", accessor.getTruststorePath());
    assertEquals("", accessor.getTruststorePassword());
    assertEquals("", accessor.getCaCertPath());
    assertEquals("", accessor.getUsername());
    assertEquals("", accessor.getPassword());
    assertEquals("", accessor.getApiKey());
    assertEquals("", accessor.getBearerToken());
    assertEquals(OpType.INDEX, accessor.getOpType());
    assertEquals("", accessor.getPipeline());
    assertEquals(DEFAULT_MAX_RETRIES, accessor.getMaxRetries());
    assertEquals(DEFAULT_RETRY_INITIAL_DELAY_MS, accessor.getRetryInitialDelayMs());
    assertEquals(DEFAULT_RETRY_MAX_DELAY_MS, accessor.getRetryMaxDelayMs());
    assertTrue(accessor.getDocumentFormatter() instanceof DocumentFormatter.Default);

    DirectDataOperator direct = repository.getOrCreateOperator(DirectDataOperator.class);
    assertTrue(accessor.getCommitLogReader(direct.getContext()).isEmpty());
  }

  @Test
  void testAccessorSerializable() throws IOException, ClassNotFoundException {
    Map<String, Object> cfg =
        ImmutableMap.<String, Object>builder()
            .put("elasticsearch.scheme", "https")
            .put("elasticsearch.api-key", "encoded-key")
            .put("elasticsearch.op-type", "create")
            .put("elasticsearch.pipeline", "my-pipeline")
            .put("elasticsearch.flush-interval-ms", 1500)
            .build();
    ElasticsearchAccessor accessor =
        new ElasticsearchAccessor(
            repository.getEntity("test"), URI.create("elastic://example.com/my_index"), cfg);

    ElasticsearchAccessor cloned = TestUtils.assertSerializable(accessor);
    assertEquals(accessor.getUri(), cloned.getUri());
    assertEquals(OpType.CREATE, cloned.getOpType());
    assertEquals("my-pipeline", cloned.getPipeline());
    assertEquals("encoded-key", cloned.getApiKey());
    assertEquals(Optional.of(Duration.ofMillis(1500)), cloned.getFlushInterval());
  }

  @Test
  void testConfiguration() {
    Map<String, Object> cfg =
        ImmutableMap.<String, Object>builder()
            .put("elasticsearch.scheme", "https")
            .put("elasticsearch.connect-timeout-ms", 10)
            .put("elasticsearch.connection-request-timeout-ms", 20)
            .put("elasticsearch.socket-timeout-ms", 30)
            .put("elasticsearch.concurrent-batch-requests", 4)
            .put("elasticsearch.batch-size", 250)
            .put("elasticsearch.bulk-size-mb", 5)
            .put("elasticsearch.flush-interval-ms", 2000)
            .put("elasticsearch.keystore-type", "JKS")
            .put("elasticsearch.keystore-path", "/opt/k1")
            .put("elasticsearch.keystore-password", "secret")
            .put("elasticsearch.truststore-type", "PKCS12")
            .put("elasticsearch.truststore-path", "/opt/k2")
            .put("elasticsearch.truststore-password", "secret2")
            .put("elasticsearch.username", "elastic")
            .put("elasticsearch.password", "changeme")
            .put("elasticsearch.op-type", "CREATE")
            .put("elasticsearch.pipeline", "ingest-v1")
            .put("elasticsearch.max-retries", 5)
            .put("elasticsearch.retry-initial-delay-ms", 50)
            .put("elasticsearch.retry-max-delay-ms", 5000)
            .build();

    ElasticsearchAccessor accessor =
        new ElasticsearchAccessor(
            repository.getEntity("test"), URI.create("elastic://example.com/my_index"), cfg);
    assertEquals("https", accessor.getScheme());
    assertEquals(10, accessor.getConnectTimeoutMs());
    assertEquals(20, accessor.getConnectionRequestTimeoutMs());
    assertEquals(30, accessor.getSocketTimeoutMs());
    assertEquals(4, accessor.getConcurrentRequests());
    assertEquals(250, accessor.getBatchSize());
    assertEquals(5, accessor.getBulkSizeMb());
    assertEquals(2000, accessor.getFlushIntervalMs());
    assertEquals(Optional.of(Duration.ofMillis(2000)), accessor.getFlushInterval());
    assertEquals("my_index", accessor.getIndexName());
    assertEquals("JKS", accessor.getKeystoreType());
    assertEquals("/opt/k1", accessor.getKeystorePath());
    assertEquals("secret", accessor.getKeystorePassword());
    assertEquals("PKCS12", accessor.getTruststoreType());
    assertEquals("/opt/k2", accessor.getTruststorePath());
    assertEquals("secret2", accessor.getTruststorePassword());
    assertEquals("elastic", accessor.getUsername());
    assertEquals("changeme", accessor.getPassword());
    assertEquals(OpType.CREATE, accessor.getOpType());
    assertEquals("ingest-v1", accessor.getPipeline());
    assertEquals(5, accessor.getMaxRetries());
    assertEquals(50, accessor.getRetryInitialDelayMs());
    assertEquals(5000, accessor.getRetryMaxDelayMs());
  }

  @Test
  void testConfigurationValidation() {
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.scheme", "ftp")));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.op-type", "update")));
    assertThrows(IllegalArgumentException.class, () -> OpType.parse(null));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.connect-timeout-ms", 0)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.connection-request-timeout-ms", 0)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.socket-timeout-ms", -1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.concurrent-batch-requests", -1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.batch-size", 0)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.bulk-size-mb", 0)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.flush-interval-ms", -1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.max-retries", -1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> createAccessor(Map.of("elasticsearch.retry-initial-delay-ms", -1)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            createAccessor(
                Map.of(
                    "elasticsearch.retry-initial-delay-ms", 500,
                    "elasticsearch.retry-max-delay-ms", 100)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            createAccessor(
                Map.of(
                    "elasticsearch.truststore-path", "/opt/trust.p12",
                    "elasticsearch.ca-cert-path", "/opt/ca.crt")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            createAccessor(
                Map.of(
                    "elasticsearch.api-key", "abc",
                    "elasticsearch.bearer-token", "def")));
  }

  @Test
  void testParseIndexName() {
    assertEquals(
        "my_index", parseIndexName(URI.create("elastic://example.com:9093/my_index/?query=2")));
    assertEquals("my_index", parseIndexName(URI.create("elastic://example.com/my_index")));
    assertEquals("my_index", parseIndexName(URI.create("elastic://example.com/my_index/")));
    assertThrows(
        IllegalArgumentException.class, () -> parseIndexName(URI.create("elastic://example.com/")));
    assertThrows(
        IllegalArgumentException.class, () -> parseIndexName(URI.create("elastic://example.com")));
  }

  @Test
  void testNonElasticSchemeReturnsEmptyWriter() {
    DirectDataOperator direct = repository.getOrCreateOperator(DirectDataOperator.class);
    ElasticsearchAccessor accessor =
        new ElasticsearchAccessor(
            repository.getEntity("test"),
            URI.create("other://example.com/my_index"),
            Collections.emptyMap());
    assertTrue(accessor.getWriter(direct.getContext()).isEmpty());
  }

  private ElasticsearchAccessor createAccessor(Map<String, Object> cfg) {
    return new ElasticsearchAccessor(
        repository.getEntity("test"), URI.create("elastic://example.com/my_index"), cfg);
  }
}

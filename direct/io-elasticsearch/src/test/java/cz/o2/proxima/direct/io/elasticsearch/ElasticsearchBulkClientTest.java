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

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchBulkClient.BulkAction;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchBulkClient.ElasticsearchBulkException;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchClients.Configuration;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchClientsTest.TlsTestMaterials;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class ElasticsearchBulkClientTest {

  @Test
  void testBulkActionFormattingAndCompaction() {
    BulkAction idx = BulkAction.index("logs", "id-1", "{\"a\":1}");
    assertEquals(BulkAction.Kind.INDEX, idx.getKind());
    assertEquals("logs", idx.getIndex());
    assertEquals("id-1", idx.getId());
    assertEquals("{\"a\":1}", idx.getDocumentJson());
    assertEquals("{\"index\":{\"_index\":\"logs\",\"_id\":\"id-1\"}}\n{\"a\":1}\n", idx.asNdjson());

    // Create without explicit _id (useful for data streams)
    BulkAction createNoId = BulkAction.create("ds-logs", "", "{\n  \"msg\": \"hello\"\n}");
    assertEquals(BulkAction.Kind.CREATE, createNoId.getKind());
    assertEquals(
        "{\"create\":{\"_index\":\"ds-logs\"}}\n{\"msg\":\"hello\"}\n", createNoId.asNdjson());

    BulkAction del = BulkAction.delete("logs", "id-1");
    assertEquals(BulkAction.Kind.DELETE, del.getKind());
    assertNull(del.getDocumentJson());
    assertEquals("{\"delete\":{\"_index\":\"logs\",\"_id\":\"id-1\"}}\n", del.asNdjson());

    assertThrows(IllegalArgumentException.class, () -> BulkAction.delete("logs", ""));
    assertThrows(IllegalArgumentException.class, () -> BulkAction.delete("logs", null));
    assertThrows(IllegalArgumentException.class, () -> BulkAction.index("logs", "1", ""));
    assertThrows(IllegalArgumentException.class, () -> BulkAction.index("logs", "1", null));
    assertThrows(
        IllegalArgumentException.class, () -> BulkAction.index("logs", "1", "{\nnot-valid-json"));
  }

  @Test
  @Timeout(10)
  void testExecuteBulkSuccessWithPipelineAndAuth() throws Exception {
    List<String> capturedBodies = new CopyOnWriteArrayList<>();
    List<String> capturedUris = new CopyOnWriteArrayList<>();
    List<String> capturedAuth = new CopyOnWriteArrayList<>();
    List<String> capturedContentTypes = new CopyOnWriteArrayList<>();

    HttpServer server =
        startHttpServer(
            exchange -> {
              capturedUris.add(exchange.getRequestURI().toString());
              capturedAuth.add(exchange.getRequestHeaders().getFirst("Authorization"));
              capturedContentTypes.add(exchange.getRequestHeaders().getFirst("Content-Type"));
              capturedBodies.add(readBody(exchange));
              sendJson(
                  exchange,
                  200,
                  "{\"took\":5,\"errors\":false,\"items\":["
                      + "{\"index\":{\"_index\":\"idx\",\"_id\":\"1\",\"status\":201}},"
                      + "{\"delete\":{\"_index\":\"idx\",\"_id\":\"2\",\"status\":404,\"result\":\"not_found\"}}]}");
            });
    try {
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .apiKey("encoded-api-key")
              .build();
      try (ElasticsearchBulkClient client = ElasticsearchBulkClient.create(cfg, "my pipe/1")) {
        // Empty batch is a no-op
        client.executeBulk(Collections.emptyList());
        assertTrue(capturedBodies.isEmpty());

        client.executeBulk(
            List.of(BulkAction.index("idx", "1", "{\"v\":42}"), BulkAction.delete("idx", "2")));
      }

      assertEquals(1, capturedBodies.size());
      assertEquals("/_bulk?pipeline=my+pipe%2F1", capturedUris.get(0));
      assertEquals("ApiKey encoded-api-key", capturedAuth.get(0));
      assertEquals("application/x-ndjson", capturedContentTypes.get(0));
      assertEquals(
          "{\"index\":{\"_index\":\"idx\",\"_id\":\"1\"}}\n"
              + "{\"v\":42}\n"
              + "{\"delete\":{\"_index\":\"idx\",\"_id\":\"2\"}}\n",
          capturedBodies.get(0));
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testFailoverAcrossHostsOnConnectionError() throws Exception {
    int deadPort = findUnusedPort();
    AtomicInteger healthyHits = new AtomicInteger();
    HttpServer healthy =
        startHttpServer(
            exchange -> {
              healthyHits.incrementAndGet();
              readBody(exchange);
              sendJson(exchange, 200, "{\"took\":1,\"errors\":false,\"items\":[]}");
            });

    try {
      List<Long> sleeps = new ArrayList<>();
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + deadPort + ",127.0.0.1:" + healthy.getAddress().getPort())
              .maxRetries(2)
              .retryInitialDelayMs(50)
              .retryMaxDelayMs(500)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, sleeps::add)) {
        client.executeBulk(List.of(BulkAction.index("idx", "1", "{\"ok\":true}")));
        assertEquals(1, healthyHits.get());
        assertEquals(List.of(50L), sleeps);
      }
    } finally {
      healthy.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testConnectionErrorExhaustsRetries() throws Exception {
    int deadPort = findUnusedPort();
    List<Long> sleeps = new ArrayList<>();
    Configuration cfg =
        Configuration.builder()
            .scheme("http")
            .hostnames("127.0.0.1:" + deadPort)
            .maxRetries(2)
            .retryInitialDelayMs(10)
            .retryMaxDelayMs(100)
            .build();
    HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
    try (ElasticsearchBulkClient client =
        new ElasticsearchBulkClient(cfg, "", httpClient, null, sleeps::add)) {
      assertThrows(
          ElasticsearchBulkException.class,
          () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));
      assertEquals(List.of(10L, 20L), sleeps);
    }
  }

  @Test
  @Timeout(10)
  void testRetryableHttpStatusBackoffAndSuccess() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    HttpServer server =
        startHttpServer(
            exchange -> {
              readBody(exchange);
              int n = calls.incrementAndGet();
              if (n == 1) {
                sendJson(exchange, 429, "{\"error\":\"too_many_requests\"}");
              } else if (n == 2) {
                sendJson(exchange, 503, "{\"error\":\"service_unavailable\"}");
              } else {
                sendJson(exchange, 200, "{\"took\":2,\"errors\":false,\"items\":[]}");
              }
            });
    try {
      List<Long> sleeps = new ArrayList<>();
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .maxRetries(3)
              .retryInitialDelayMs(100)
              .retryMaxDelayMs(150)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, sleeps::add)) {
        client.executeBulk(List.of(BulkAction.index("idx", "1", "{}")));
        assertEquals(3, calls.get());
        // 100ms, then capped at 150ms
        assertEquals(List.of(100L, 150L), sleeps);
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testRetryableHttpStatusExhaustsRetries() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    HttpServer server =
        startHttpServer(
            exchange -> {
              readBody(exchange);
              calls.incrementAndGet();
              sendJson(exchange, 502, "bad gateway");
            });
    try {
      List<Long> sleeps = new ArrayList<>();
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .maxRetries(1)
              .retryInitialDelayMs(25)
              .retryMaxDelayMs(100)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, sleeps::add)) {
        ElasticsearchBulkException ex =
            assertThrows(
                ElasticsearchBulkException.class,
                () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));
        assertTrue(ex.getMessage().contains("HTTP 502"));
        assertEquals(2, calls.get());
        assertEquals(List.of(25L), sleeps);
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testPermanentHttpErrorFailsImmediately() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    HttpServer server =
        startHttpServer(
            exchange -> {
              readBody(exchange);
              calls.incrementAndGet();
              sendJson(exchange, 401, "{\"error\":\"unauthorized\"}");
            });
    try {
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .maxRetries(3)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, ms -> {})) {
        ElasticsearchBulkException ex =
            assertThrows(
                ElasticsearchBulkException.class,
                () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));
        assertTrue(ex.getMessage().contains("HTTP 401"));
        assertEquals(1, calls.get());
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testPartialBulkRetryResendsOnlyFailedRetryableItems() throws Exception {
    List<String> payloads = new CopyOnWriteArrayList<>();
    HttpServer server =
        startHttpServer(
            exchange -> {
              payloads.add(readBody(exchange));
              if (payloads.size() == 1) {
                // Item 0 succeeded, item 1 failed with 429, item 2 failed with 503
                sendJson(
                    exchange,
                    200,
                    "{\"took\":10,\"errors\":true,\"items\":["
                        + "{\"index\":{\"_index\":\"idx\",\"_id\":\"1\",\"status\":201}},"
                        + "{\"index\":{\"_index\":\"idx\",\"_id\":\"2\",\"status\":429,"
                        + "\"error\":{\"type\":\"es_rejected_execution_exception\",\"reason\":\"queue full\"}}},"
                        + "{\"index\":{\"_index\":\"idx\",\"_id\":\"3\",\"status\":503,"
                        + "\"error\":{\"type\":\"unavailable_shards_exception\",\"reason\":\"shard down\"}}}"
                        + "]}");
              } else {
                sendJson(
                    exchange,
                    200,
                    "{\"took\":3,\"errors\":false,\"items\":["
                        + "{\"index\":{\"_index\":\"idx\",\"_id\":\"2\",\"status\":201}},"
                        + "{\"index\":{\"_index\":\"idx\",\"_id\":\"3\",\"status\":201}}]}");
              }
            });
    try {
      List<Long> sleeps = new ArrayList<>();
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .maxRetries(2)
              .retryInitialDelayMs(10)
              .retryMaxDelayMs(100)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, sleeps::add)) {
        client.executeBulk(
            List.of(
                BulkAction.index("idx", "1", "{\"n\":1}"),
                BulkAction.index("idx", "2", "{\"n\":2}"),
                BulkAction.index("idx", "3", "{\"n\":3}")));
      }
      assertEquals(2, payloads.size());
      assertFalse(payloads.get(1).contains("\"_id\":\"1\""));
      assertTrue(payloads.get(1).contains("\"_id\":\"2\""));
      assertTrue(payloads.get(1).contains("\"_id\":\"3\""));
      assertEquals(List.of(10L), sleeps);
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testPartialBulkRetryExhausted() throws Exception {
    HttpServer server =
        startHttpServer(
            exchange -> {
              readBody(exchange);
              sendJson(
                  exchange,
                  200,
                  "{\"took\":1,\"errors\":true,\"items\":["
                      + "{\"index\":{\"_index\":\"idx\",\"_id\":\"1\",\"status\":429,"
                      + "\"error\":{\"type\":\"es_rejected_execution_exception\",\"reason\":\"busy\"}}}]}");
            });
    try {
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .maxRetries(1)
              .retryInitialDelayMs(0)
              .retryMaxDelayMs(0)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, ms -> {})) {
        ElasticsearchBulkException ex =
            assertThrows(
                ElasticsearchBulkException.class,
                () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));
        assertTrue(ex.getMessage().contains("retryable item failure"));
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testPermanentItemErrorsAndMalformedResponses() throws Exception {
    AtomicInteger mode = new AtomicInteger(0);
    HttpServer server =
        startHttpServer(
            exchange -> {
              readBody(exchange);
              switch (mode.get()) {
                case 0:
                  sendJson(
                      exchange,
                      200,
                      "{\"took\":1,\"errors\":true,\"items\":["
                          + "{\"index\":{\"_index\":\"idx\",\"_id\":\"1\",\"status\":400,"
                          + "\"error\":{\"type\":\"mapper_parsing_exception\",\"reason\":\"bad field\"}}},"
                          + "{\"index\":{\"_index\":\"idx\",\"_id\":\"2\",\"status\":400,"
                          + "\"error\":\"string-error\"}}]}");
                  break;
                case 1:
                  sendJson(exchange, 200, "not-json");
                  break;
                case 2:
                  sendJson(exchange, 200, "[1,2,3]");
                  break;
                default:
                  sendJson(exchange, 200, "{\"took\":1,\"errors\":true,\"items\":[]}");
                  break;
              }
            });
    try {
      Configuration cfg =
          Configuration.builder()
              .scheme("http")
              .hostnames("127.0.0.1:" + server.getAddress().getPort())
              .maxRetries(3)
              .build();
      HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
      try (ElasticsearchBulkClient client =
          new ElasticsearchBulkClient(cfg, "", httpClient, null, ms -> {})) {
        mode.set(0);
        ElasticsearchBulkException permanent =
            assertThrows(
                ElasticsearchBulkException.class,
                () ->
                    client.executeBulk(
                        List.of(
                            BulkAction.index("idx", "1", "{}"),
                            BulkAction.index("idx", "2", "{}"))));
        assertTrue(permanent.getMessage().contains("mapper_parsing_exception"));
        assertTrue(permanent.getMessage().contains("string-error"));

        mode.set(1);
        assertThrows(
            ElasticsearchBulkException.class,
            () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));

        mode.set(2);
        assertThrows(
            ElasticsearchBulkException.class,
            () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));

        mode.set(3);
        ElasticsearchBulkException noDetails =
            assertThrows(
                ElasticsearchBulkException.class,
                () -> client.executeBulk(List.of(BulkAction.index("idx", "1", "{}"))));
        assertTrue(noDetails.getMessage().contains("without item error details"));
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(15)
  void testHttpsWithPemCaAndMtls(@TempDir Path tempDir) throws Exception {
    TlsTestMaterials tls = TlsTestMaterials.generate(tempDir);

    // 1. Server TLS + client verifying via PEM CA cert + Bearer token
    List<String> pemAuthHeaders = new CopyOnWriteArrayList<>();
    HttpsServer pemServer = startHttpsServer(tls, false, pemAuthHeaders);
    try {
      Configuration cfg =
          Configuration.builder()
              .scheme("https")
              .hostnames("127.0.0.1:" + pemServer.getAddress().getPort())
              .caCertPath(tls.serverCaPem.toString())
              .bearerToken("service-token-123")
              .build();
      try (ElasticsearchBulkClient client = ElasticsearchBulkClient.create(cfg, "")) {
        client.executeBulk(List.of(BulkAction.index("secure-idx", "1", "{\"ok\":1}")));
      }
      assertEquals(List.of("Bearer service-token-123"), pemAuthHeaders);
    } finally {
      pemServer.stop(0);
    }

    // 2. Mutual TLS (server requires client certificate) + Basic Auth
    List<String> mtlsAuthHeaders = new CopyOnWriteArrayList<>();
    HttpsServer mtlsServer = startHttpsServer(tls, true, mtlsAuthHeaders);
    try {
      Configuration cfg =
          Configuration.builder()
              .scheme("https")
              .hostnames("127.0.0.1:" + mtlsServer.getAddress().getPort())
              .keystoreType("PKCS12")
              .keystorePath(tls.clientKeystore.toString())
              .keystorePassword(TlsTestMaterials.PASSWORD)
              .truststoreType("PKCS12")
              .truststorePath(tls.clientTruststore.toString())
              .truststorePassword(TlsTestMaterials.PASSWORD)
              .username("elastic")
              .password("secret")
              .build();
      try (ElasticsearchBulkClient client = ElasticsearchBulkClient.create(cfg, "")) {
        client.executeBulk(List.of(BulkAction.create("secure-ds", "1", "{\"ok\":2}")));
      }
      assertEquals(1, mtlsAuthHeaders.size());
      assertTrue(mtlsAuthHeaders.get(0).startsWith("Basic "));
    } finally {
      mtlsServer.stop(0);
    }
  }

  @Test
  void testBackoffComputation() {
    Configuration cfg =
        Configuration.builder()
            .hostnames("localhost:9200")
            .retryInitialDelayMs(100)
            .retryMaxDelayMs(1000)
            .build();
    HttpClient httpClient = ElasticsearchClients.createHttpClient(cfg, null);
    try (ElasticsearchBulkClient client =
        new ElasticsearchBulkClient(cfg, "", httpClient, null, ms -> {})) {
      assertEquals(100L, client.computeBackoffMs(0));
      assertEquals(200L, client.computeBackoffMs(1));
      assertEquals(400L, client.computeBackoffMs(2));
      assertEquals(800L, client.computeBackoffMs(3));
      assertEquals(1000L, client.computeBackoffMs(4));
      assertEquals(1000L, client.computeBackoffMs(30));
      assertEquals(1, client.getBulkEndpoints().size());
    }
  }

  private static HttpsServer startHttpsServer(
      TlsTestMaterials tls, boolean requireClientAuth, List<String> capturedAuthHeaders)
      throws Exception {
    Configuration serverSslCfg =
        Configuration.builder()
            .scheme("https")
            .keystoreType("PKCS12")
            .keystorePath(tls.serverKeystore.toString())
            .keystorePassword(TlsTestMaterials.PASSWORD)
            .truststoreType("PKCS12")
            .truststorePath(requireClientAuth ? tls.serverTruststore.toString() : "")
            .truststorePassword(requireClientAuth ? TlsTestMaterials.PASSWORD : "")
            .build();
    SSLContext sslContext = ElasticsearchClients.createSslContext(serverSslCfg);

    HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setHttpsConfigurator(
        new HttpsConfigurator(sslContext) {
          @Override
          public void configure(HttpsParameters params) {
            SSLParameters sslParams = getSSLContext().getDefaultSSLParameters();
            sslParams.setNeedClientAuth(requireClientAuth);
            params.setSSLParameters(sslParams);
          }
        });
    server.createContext(
        "/_bulk",
        exchange -> {
          readBody(exchange);
          String auth = exchange.getRequestHeaders().getFirst("Authorization");
          if (auth == null || auth.isEmpty()) {
            sendJson(exchange, 401, "{\"error\":\"missing auth\"}");
          } else {
            capturedAuthHeaders.add(auth);
            sendJson(exchange, 200, "{\"took\":1,\"errors\":false,\"items\":[]}");
          }
        });
    server.start();
    return server;
  }

  private interface ExchangeHandler {
    void handle(HttpExchange exchange) throws IOException;
  }

  private static HttpServer startHttpServer(ExchangeHandler handler) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/_bulk", handler::handle);
    server.start();
    return server;
  }

  private static String readBody(HttpExchange exchange) throws IOException {
    return new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
  }

  private static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream os = exchange.getResponseBody()) {
      os.write(bytes);
    }
  }

  private static int findUnusedPort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
